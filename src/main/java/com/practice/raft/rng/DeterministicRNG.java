package com.practice.raft.rng;

import java.util.SplittableRandom;
import org.springframework.stereotype.Component;

@Component
public class DeterministicRNG {

    private SplittableRandom rng = new SplittableRandom(42L);

    public long nextLong() {
        return this.rng.nextLong(250L);
    }
}
