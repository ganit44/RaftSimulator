package com.practice.raft.service;

import com.practice.raft.models.Node;
import com.practice.raft.rng.DeterministicRNG;
import com.practice.raft.simulation.Event.ClientCommandEvent;
import com.practice.raft.simulation.RaftSimulator;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class RaftService {

    private static final Logger logger = LoggerFactory.getLogger(RaftService.class);
    private final RaftSimulator simulator;
    private final DeterministicRNG rng;

    RaftService(RaftSimulator simulator, DeterministicRNG rng) {
        this.simulator = simulator;
        this.rng = rng;
    }

    public void runTask() {
        int totalNodes = 5;
        List<Node> nodes = new ArrayList<>();

        List<Integer> allNodeIDs = IntStream.range(0, totalNodes).boxed().toList();

        IntStream.range(0, totalNodes)
            .boxed()
            .forEach(i -> nodes.add(new Node(i, allNodeIDs, simulator, rng)));

        simulator.setNodes(nodes);

        List.of(
            new ClientCommandEvent(1000L, 1, "set x=5"),
            new ClientCommandEvent(1001L, 4, "set x=5")
        ).forEach(simulator::injectEvent);

        nodes.forEach(node -> node.start());
        //nodes.forEach(Node::start);

        simulator.runUntil(10000);

        System.out.println("Raft simulation completed.");
    }
}
