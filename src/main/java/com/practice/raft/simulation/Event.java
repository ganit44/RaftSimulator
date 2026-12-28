package com.practice.raft.simulation;

/**
 * Event
 */

/*
String eventname,
long eventid,
long deliverAt,
Runnable action
*/
public interface Event extends Comparable<Event> {
    long deliverAt();

    Runnable action();

    @Override
    default int compareTo(Event o) {
        return Long.compare(this.deliverAt(), o.deliverAt());
    }

    public record InternalEvent(
        String eventname,
        long eventid,
        long deliverAt,
        Runnable action
    ) implements Event {
        @Override
        public Runnable action() {
            return action;
        }
    }

    public record ClientCommandEvent(
        long deliverAt,
        int toNodeId,
        String command
    ) implements Event {
        @Override
        public Runnable action() {
            return () -> {
                System.out.println();
            };
        }

        public int toNodeId() {
            return toNodeId;
        }

        public String command() {
            return command;
        }
    }
}
