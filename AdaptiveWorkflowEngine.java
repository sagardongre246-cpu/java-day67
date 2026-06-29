import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class AdaptiveWorkflowEngine {

    static class Task {

        String id;
        int priority;
        int executionTime;

        List<Task> dependencies = new ArrayList<>();

        volatile boolean completed = false;

        long waitingStart = System.currentTimeMillis();

        Task(String id, int priority, int executionTime) {
            this.id = id;
            this.priority = priority;
            this.executionTime = executionTime;
        }

        synchronized void boostPriority() {
            long wait =
                    (System.currentTimeMillis() - waitingStart) / 1000;

            if (wait > 5)
                priority += wait / 5;
        }

        @Override
        public String toString() {
            return id + " Priority=" + priority;
        }
    }

    static class Scheduler {

        private final List<Task> tasks;

        Scheduler(List<Task> tasks) {
            this.tasks = tasks;
        }

        boolean detectCycle() {

            Set<Task> visited = new HashSet<>();
            Set<Task> stack = new HashSet<>();

            for (Task t : tasks)
                if (dfs(t, visited, stack))
                    return true;

            return false;
        }

        private boolean dfs(Task node,
                            Set<Task> visited,
                            Set<Task> stack) {

            if (stack.contains(node))
                return true;

            if (visited.contains(node))
                return false;

            visited.add(node);
            stack.add(node);

            for (Task dep : node.dependencies)
                if (dfs(dep, visited, stack))
                    return true;

            stack.remove(node);

            return false;
        }

        PriorityBlockingQueue<Task> createReadyQueue() {

            PriorityBlockingQueue<Task> queue =
                    new PriorityBlockingQueue<>(10,
                            (a, b) -> b.priority - a.priority);

            for (Task t : tasks)
                if (t.dependencies.isEmpty())
                    queue.offer(t);

            return queue;
        }
    }

    static class Worker implements Runnable {

        private final PriorityBlockingQueue<Task> queue;
        private final List<Task> allTasks;
        private final AtomicInteger completedCount;

        Worker(PriorityBlockingQueue<Task> queue,
               List<Task> tasks,
               AtomicInteger completedCount) {

            this.queue = queue;
            this.allTasks = tasks;
            this.completedCount = completedCount;
        }

        @Override
        public void run() {

            while (completedCount.get() < allTasks.size()) {

                try {

                    Task task = queue.poll(2, TimeUnit.SECONDS);

                    if (task == null)
                        continue;

                    if (task.completed)
                        continue;

                    boolean ready = true;

                    for (Task dep : task.dependencies)
                        if (!dep.completed)
                            ready = false;

                    if (!ready) {
                        task.boostPriority();
                        queue.offer(task);
                        continue;
                    }

                    System.out.println(Thread.currentThread().getName()
                            + " executing " + task.id);

                    Thread.sleep(task.executionTime);

                    task.completed = true;

                    completedCount.incrementAndGet();

                    for (Task next : allTasks) {

                        if (next.completed)
                            continue;

                        if (next.dependencies.contains(task))
                            queue.offer(next);
                    }

                } catch (Exception ignored) {
                }
            }
        }
    }

    static class Statistics {

        static void print(List<Task> tasks) {

            System.out.println("\n========= REPORT =========");

            int totalPriority = 0;

            for (Task t : tasks) {

                totalPriority += t.priority;

                System.out.printf(
                        "%s -> Completed=%s Priority=%d%n",
                        t.id,
                        t.completed,
                        t.priority
                );
            }

            System.out.println("----------------------------");
            System.out.println("Tasks : " + tasks.size());
            System.out.println("Average Priority : "
                    + (double) totalPriority / tasks.size());
        }
    }

    public static void main(String[] args) throws Exception {

        Task login = new Task("Authentication", 10, 900);

        Task db = new Task("Database", 9, 1200);

        Task api = new Task("API", 8, 1000);

        Task cache = new Task("Cache", 6, 700);

        Task ui = new Task("Frontend", 5, 600);

        Task report = new Task("Report", 4, 1100);

        api.dependencies.add(login);
        api.dependencies.add(db);

        cache.dependencies.add(db);

        ui.dependencies.add(api);

        report.dependencies.add(ui);
        report.dependencies.add(cache);

        List<Task> tasks =
                Arrays.asList(login, db, api, cache, ui, report);

        Scheduler scheduler = new Scheduler(tasks);

        if (scheduler.detectCycle()) {

            System.out.println("Cycle detected.");
            return;
        }

        PriorityBlockingQueue<Task> queue =
                scheduler.createReadyQueue();

        AtomicInteger finished = new AtomicInteger();

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        for (int i = 0; i < 3; i++)
            executor.execute(new Worker(queue, tasks, finished));

        executor.shutdown();

        executor.awaitTermination(5, TimeUnit.MINUTES);

        Statistics.print(tasks);
    }
}