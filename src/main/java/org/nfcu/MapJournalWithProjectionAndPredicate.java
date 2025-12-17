package org.nfcu;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.EntryEventType;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.FunctionEx;
import com.hazelcast.function.PredicateEx;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.pipeline.JournalInitialPosition;
import com.hazelcast.map.IMap;
import com.hazelcast.jet.pipeline.Pipeline;
import com.hazelcast.jet.pipeline.Sinks;
import com.hazelcast.jet.pipeline.Sources;

public class MapJournalWithProjectionAndPredicate {

    static final String MAP_NAME = "demo-map";

    public static void main(String[] args) throws Exception {

        ClientConfig clientConfig = new ClientConfig();
        HazelcastInstance hz = HazelcastClient.newHazelcastClient(clientConfig);

        IMap<String, String> map = hz.getMap(MAP_NAME);

        // ---- Build Jet pipeline ----
        Pipeline p = Pipeline.create();

        p.readFrom(Sources.mapJournal(
                                MAP_NAME,
                                JournalInitialPosition.START_FROM_OLDEST,
                                FunctionEx.identity(),
                                PredicateEx.alwaysTrue()
                        )
                )
                .withIngestionTimestamps()
                // The FunctionEx.identity() projection causes us to get a full
                // EventJournalEntryEvent, rather than a simple Map.Entry, so we
                // can now filter on event type.
                .filter(e -> e.getType() != EntryEventType.REMOVED)
                .writeTo(Sinks.logger());

        JobConfig jc = new JobConfig();
        jc.addPackage("org.nfcu");
        jc.setName("MapJournalWithProjectionAndPredicate");

        Job j = hz.getJet().newJob(p, jc);

        // ---- Mutate the map ----
        map.put("a", "one");
        map.put("b", "two");
        map.put("a", "ONE");
        map.remove("b");


        // Give Jet time to consume
        //TimeUnit.SECONDS.sleep(5);

        // Disconnect
        hz.shutdown();
    }

}

