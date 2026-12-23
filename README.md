# Raft Simulator

A deterministic discrete-event simulator for the Raft consensus algorithm, built with Java 25 and Spring Boot.

## Algorithm Reference

The implementation is based on the Raft algorithm as presented in Martin Kleppmann's Distributed Systems lecture notes:
- [Distributed Systems Notes (University of Cambridge)](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf)

## Implementation Status

- **Implemented:** Leader election (node states, randomized election timeouts via deterministic RNG, `VoteRequest` / `VoteResponse` handling, term updates, and leader election).
- **Pending:** Proper log replication and safety guarantees.

## Project Structure

- `src/main/java/com/practice/raft/RaftApplication.java` — Spring Boot entry point (`ApplicationRunner` that triggers `RaftService.runTask()`).
- `src/main/java/com/practice/raft/service/RaftService.java` — Sets up and runs the simulation.
- `src/main/java/com/practice/raft/simulation/RaftSimulator.java` — Priority-queue-based discrete-event simulator (`scheduleAfter`, `runUntil`, `sendMessage`).
- `src/main/java/com/practice/raft/models/` — `Node` and `NodeState` (`FOLLOWER`, `CANDIDATE`, `LEADER`).
- `src/main/java/com/practice/raft/messages/` — `Message`, `VoteRequest`, `VoteResponse`, `LogRequest`, `LogResponse`.
- `src/main/java/com/practice/raft/logs/LogEntry.java` — Log entry model.
- `src/main/java/com/practice/raft/rng/DeterministicRNG.java` — Deterministic random number generator for reproducible election timeouts.

## Prerequisites

- Java 25

## How to Run

On Linux/macOS:
```bash
./gradlew bootRun
```

On Windows:
```powershell
.\gradlew.bat bootRun
```
