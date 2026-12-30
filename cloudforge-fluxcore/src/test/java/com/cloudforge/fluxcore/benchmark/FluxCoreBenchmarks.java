package com.cloudforge.fluxcore.benchmark;

import com.cloudforge.fluxcore.dag.DagGraph;
import com.cloudforge.fluxcore.dag.KahnTopologicalScheduler;
import com.cloudforge.fluxcore.hashing.ConsistentHashRing;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.util.List;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class FluxCoreBenchmarks {

    private static final int DAG_NODE_COUNT = 500;
    private static final int HASH_LOOKUP_BATCH = 100_000;

    private DagGraph dag500;
    private ConsistentHashRing hashRing;
    private String[] lookupKeys;

    @Setup(Level.Trial)
    public void setUp() {
        DagGraph.Builder builder = DagGraph.builder();
        int width = 20;
        for (int i = 0; i < DAG_NODE_COUNT; i++) {
            String nodeId = "node-" + i;
            builder.addNode(nodeId, "DEPLOY", 100L + (i % 10) * 50L);
            if (i >= width) {
                int layerStart = ((i / width) - 1) * width;
                builder.addEdge("node-" + (layerStart + (i % width)), nodeId);
                builder.addEdge("node-" + (layerStart + ((i + 1) % width)), nodeId);
            }
        }
        dag500 = builder.build();

        hashRing = new ConsistentHashRing(150);
        for (int i = 1; i <= 16; i++) {
            hashRing.addNode("worker-" + i);
        }

        lookupKeys = new String[HASH_LOOKUP_BATCH];
        for (int i = 0; i < HASH_LOOKUP_BATCH; i++) {
            lookupKeys[i] = "deployment-task-routing-key-" + i;
        }
    }

    @Benchmark
    public List<List<String>> benchmarkKahnWaves500NodeDag() {
        return KahnTopologicalScheduler.computeExecutionWaves(dag500);
    }

    @Benchmark
    @OperationsPerInvocation(HASH_LOOKUP_BATCH)
    public void benchmarkConsistentHashRing100kLookups(Blackhole blackhole) {
        for (String key : lookupKeys) {
            blackhole.consume(hashRing.getNode(key));
        }
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(FluxCoreBenchmarks.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
