import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.LockSupport;

public class Barrier {
    private final Object lock = new Object();
    private final int group;
    private int waiting;
    private long generation = 0;
    private final List<Thread> waitingThread = new ArrayList<>();

    public Barrier(int group) {
        if (group <= 0) {
            throw new IllegalArgumentException("Число потоков должно быть положительным");
        }
        this.group = group;
        this.waiting = group;
    }

    public void await() {
        long myGeneration;
        List<Thread> toUnpark = null;
        Thread current = Thread.currentThread();

        synchronized (lock) {
            myGeneration = generation;
            if (waiting > 1) {
                waiting--;
                waitingThread.add(current);
            } else {
                // n-й поток сбрасывает барьер, переводит поколение и освобождает ждущих
                waiting = group;
                generation++;
                toUnpark = new ArrayList<>(waitingThread);
                waitingThread.clear();
            }
        }

        if (toUnpark != null) {
            for (Thread t : toUnpark) {
                if (t != current) {
                    LockSupport.unpark(t);
                }
            }
            return;
        }

        //первые n-1 потоков ждут перехода барьера в следующее поколение
        while (true) {
            synchronized (lock) {
                if (generation != myGeneration) {
                    return;
                }
            }
            LockSupport.park(this);
        }
    }
}