package com.getcapacitor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class PluginEventListenerTest {

    private static final String EVENT = "testEvent";

    @Test(timeout = 10000)
    public void addListener_whileNotifyIsRetainingTheEvent_receivesTheEvent() throws Exception {
        TestPlugin plugin = new TestPlugin();
        PausingMap retained = new PausingMap();
        setField(plugin, "retainedEventArguments", retained);
        RecordingCall listener = new RecordingCall();
        JSObject event = new JSObject().put("value", 1);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread notifier = newThread(() -> plugin.notifyListeners(EVENT, event, true), failure);
        retained.pause.thread = notifier;
        notifier.start();
        assertTrue("notifyListeners did not reach the retained events", retained.pause.reached.await(5, TimeUnit.SECONDS));

        // notifyListeners has found no listener and is about to retain the event.
        // Add the first listener from another thread, as the CapacitorPlugins thread would.
        Thread adder = newThread(() -> plugin.addListener(listener), failure);
        adder.start();
        awaitWaitingOrFinished(adder);

        retained.pause.resume.countDown();
        notifier.join(5000);
        adder.join(5000);
        assertFalse(notifier.isAlive() || adder.isAlive());
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }

        assertEquals(1, listener.received.size());
        assertSame(event, listener.received.get(0));
    }

    @Test(timeout = 10000)
    public void listenerMethods_whileNotifyCopiesTheListeners_waitForTheCopy() throws Exception {
        TestPlugin plugin = new TestPlugin();
        RecordingCall saved = new RecordingCall();
        PausingList listeners = new PausingList();
        listeners.add(new RecordingCall());
        listeners.add(saved);
        Map<String, List<PluginCall>> eventListeners = new HashMap<>();
        eventListeners.put(EVENT, listeners);
        setField(plugin, "eventListeners", eventListeners);
        Bridge bridge = mock(Bridge.class);
        when(bridge.getSavedCall("saved")).thenReturn(saved);
        plugin.setBridge(bridge);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread notifier = newThread(() -> plugin.notifyListeners(EVENT, new JSObject(), false), failure);
        listeners.pause.thread = notifier;
        notifier.start();
        assertTrue("notifyListeners did not copy the listeners", listeners.pause.reached.await(5, TimeUnit.SECONDS));

        // notifyListeners is copying the listener list. Reading or changing the listeners on another thread must wait for it.
        Map<String, Runnable> methods = new LinkedHashMap<>();
        methods.put("addListener", () -> plugin.addListener(new RecordingCall()));
        methods.put("removeListener", () -> plugin.removeListener(new RecordingCall(new JSObject().put("callbackId", "saved"))));
        methods.put("removeAllListeners()", plugin::removeAllListeners);
        methods.put("removeAllListeners(call)", () -> plugin.removeAllListeners(new RecordingCall()));
        methods.put("hasListeners", () -> plugin.hasListeners(EVENT));
        List<Thread> threads = new ArrayList<>();
        List<String> didNotWait = new ArrayList<>();
        for (Map.Entry<String, Runnable> method : methods.entrySet()) {
            Thread thread = newThread(method.getValue(), failure);
            thread.start();
            awaitWaitingOrFinished(thread);
            if (!thread.isAlive()) {
                didNotWait.add(method.getKey());
            }
            threads.add(thread);
        }

        listeners.pause.resume.countDown();
        notifier.join(5000);
        for (Thread thread : threads) {
            thread.join(5000);
        }
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }

        assertEquals(Collections.emptyList(), didNotWait);
    }

    @Test(timeout = 10000)
    public void notifyListeners_otherThreadsCanUseListenersWhileAListenerIsCalled() {
        TestPlugin plugin = new TestPlugin();
        List<Boolean> otherThreadFinished = new ArrayList<>();
        RecordingCall listener = new RecordingCall() {
            @Override
            public void resolve(JSObject data) {
                otherThreadFinished.add(runsOnOtherThread(() -> plugin.hasListeners(EVENT)));
            }
        };
        plugin.addListener(listener);

        plugin.notifyListeners(EVENT, new JSObject(), false);

        assertEquals(Collections.singletonList(true), otherThreadFinished);
    }

    @Test(timeout = 10000)
    public void addListener_otherThreadsCanUseListenersWhileRetainedEventsAreSent() {
        List<Boolean> otherThreadFinished = new ArrayList<>();
        TestPlugin plugin = new TestPlugin() {
            @Override
            protected void notifyListeners(String eventName, JSObject data) {
                // A plugin may override notifyListeners and take its own locks here
                otherThreadFinished.add(runsOnOtherThread(() -> hasListeners(EVENT)));
                super.notifyListeners(eventName, data);
            }
        };
        plugin.notifyListeners(EVENT, new JSObject(), true);
        RecordingCall listener = new RecordingCall();

        plugin.addListener(listener);

        assertEquals(Collections.singletonList(true), otherThreadFinished);
        assertEquals(1, listener.received.size());
    }

    private static Thread newThread(Runnable task, AtomicReference<Throwable> failure) {
        Thread thread = new Thread(task);
        thread.setUncaughtExceptionHandler((t, e) -> failure.compareAndSet(null, e));
        return thread;
    }

    /**
     * Runs the task on another thread and returns whether it finished, instead of waiting for this thread.
     */
    private static boolean runsOnOtherThread(Runnable task) {
        Thread thread = new Thread(task);
        thread.start();
        try {
            thread.join(2000);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return !thread.isAlive();
    }

    /**
     * Waits until the thread has finished or is waiting for a lock that another thread holds.
     */
    private static void awaitWaitingOrFinished(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED && thread.getState() != Thread.State.WAITING) {
            if (System.nanoTime() > deadline) {
                fail("thread neither finished nor waited: " + thread.getState());
            }
            Thread.sleep(1);
        }
    }

    private static void setField(Plugin plugin, String name, Object value) throws Exception {
        Field field = Plugin.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(plugin, value);
    }

    private static class TestPlugin extends Plugin {

        // The default tag uses TextUtils, which is not available in JVM unit tests
        @Override
        protected String getLogTag() {
            return "TestPlugin";
        }
    }

    /**
     * Stops the thread set in {@code thread} the first time it reaches {@link #here()}, until {@code resume} is counted down.
     */
    private static class Pause {

        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);
        volatile Thread thread;

        void here() {
            if (Thread.currentThread() == thread && reached.getCount() > 0) {
                reached.countDown();
                try {
                    if (!resume.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("not resumed");
                    }
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }

    /**
     * Retained events map that pauses when it is read, which notifyListeners does after it has found no listener and
     * before it retains the event.
     */
    private static class PausingMap extends HashMap<String, List<JSObject>> {

        final Pause pause = new Pause();

        @Override
        public List<JSObject> get(Object key) {
            pause.here();
            return super.get(key);
        }
    }

    /**
     * Listener list that pauses when notifyListeners copies it.
     */
    private static class PausingList extends ArrayList<PluginCall> {

        final Pause pause = new Pause();

        @Override
        public Object[] toArray() {
            pause.here();
            return super.toArray();
        }
    }

    private static class RecordingCall extends PluginCall {

        final List<JSObject> received = Collections.synchronizedList(new ArrayList<>());

        RecordingCall() {
            this(new JSObject());
        }

        RecordingCall(JSObject data) {
            super(null, "TestPlugin", "callbackId", "addListener", data.put("eventName", EVENT));
        }

        @Override
        public void resolve(JSObject data) {
            received.add(data);
        }

        @Override
        public void resolve() {}
    }
}
