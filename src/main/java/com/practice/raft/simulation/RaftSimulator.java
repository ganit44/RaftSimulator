package com.practice.raft.simulation;

import com.practice.raft.messages.Message;
import com.practice.raft.models.Node;
import com.practice.raft.simulation.Event.ClientCommandEvent;
import com.practice.raft.simulation.Event.InternalEvent;
import java.util.List;
import java.util.PriorityQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class RaftSimulator {

    private static final Logger logger = LoggerFactory.getLogger(RaftSimulator.class);

    private PriorityQueue<Event> priorityQueue = new PriorityQueue<>();

    private List<Node> nodes;

    private long nowMillis = 0L;

    private long eventCount = 0L;

    public RaftSimulator(List<Node> nodes) {
        this.nodes = nodes;
    }

    public long nowMillis() {
        return nowMillis;
    }

    public void setNodes(List<Node> nodes) {
        this.nodes = nodes;
    }

    public void scheduleAfter(String eventName, long deliverAt, Runnable action) {
        long at = nowMillis + deliverAt;
        logger.info("{} event scheduled at {}", eventName, at);
        this.priorityQueue.offer(new InternalEvent(eventName, ++eventCount, at, action));
    }

    public void runUntil(long endMillis) {
        while (!this.priorityQueue.isEmpty()) {
            Event next = this.priorityQueue.peek();
            if (next.deliverAt() >= endMillis) break;

            nowMillis = next.deliverAt();
            next = this.priorityQueue.poll();
            if (next instanceof InternalEvent) next.action().run();
            else if (next instanceof ClientCommandEvent) {
                nodes.get(((ClientCommandEvent) next).toNodeId()).reactOnEvent(next);
            }
        }
    }

    public void injectEvent(Event injectedEvent) {
        this.priorityQueue.offer(injectedEvent);
    }

    public void cancelEvent(InternalEvent tobeCancelledEvent) {
        String eventName = tobeCancelledEvent.eventname();
        logger.info("Cancelling Event : {}", eventName);
        boolean removed = this.priorityQueue.remove(tobeCancelledEvent);
        if (removed) {
            logger.info("Cancelled event : {}", eventName);
        }
    }

    public void sendMessage(String eventName, int fromNodeId, int toNodeId, Message msg) {
        this.scheduleAfter(eventName, 0, () -> {
            logger.info("send messgage from {} to {}", fromNodeId, toNodeId);
            nodes.get(toNodeId).reactOnMessage(fromNodeId, msg);
        });
    }
}
