package com.practice.raft;

import com.practice.raft.service.RaftService;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;

@SpringBootApplication
public class RaftApplication implements ApplicationRunner {

    private final RaftService raftService;

    public RaftApplication(RaftService raftService) {
        this.raftService = raftService;
    }

    public static void main(String[] args) {
        ApplicationContext context = SpringApplication.run(
            RaftApplication.class,
            args
        );
        System.exit(SpringApplication.exit(context));
    }

    @Override
    public void run(ApplicationArguments args) {
        raftService.runTask();
    }
}
