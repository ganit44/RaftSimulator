package com.practice.raft.simulation;

/**
 * Event
 */
public record Event(
    String eventname,
    long eventid,
    long deliverAt,
    Runnable action
) implements Comparable<Event> {
    @Override
    public int compareTo(Event o) {
        return Long.compare(this.deliverAt, o.deliverAt);
    }
}
