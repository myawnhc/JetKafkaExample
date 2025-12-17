package org.nfcu;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.UserCodeNamespaceConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.pipeline.JournalInitialPosition;
import com.hazelcast.map.IMap;
import com.hazelcast.jet.pipeline.Pipeline;
import com.hazelcast.jet.pipeline.Sinks;
import com.hazelcast.jet.pipeline.Sources;

public class MapJournalWithProjectionAndPredicate {

    static final String MAP_NAME = "demo-map";
    static final String UCN_NAMESPACE = "default";

    public static void main(String[] args) throws Exception {

        ClientConfig clientConfig = new ClientConfig();

        // We cannot statically add this to the ClientConfig; we have to dynamically
        // add it after the client connects.
        UserCodeNamespaceConfig userCodeNamespaceConfig = new UserCodeNamespaceConfig();
        userCodeNamespaceConfig.setName(UCN_NAMESPACE);
        userCodeNamespaceConfig.addClass(PipelineHelpers.class);
        // Should these need to be added separately?  Get CNFE either with or without them
        userCodeNamespaceConfig.addClass(PipelineHelpers.AddedAndUpdatedEventsPredicate.class);
        userCodeNamespaceConfig.addClass(PipelineHelpers.LoggableEventProjection.class);

        HazelcastInstance hz = HazelcastClient.newHazelcastClient(clientConfig);
        hz.getConfig().getNamespacesConfig().addNamespaceConfig(userCodeNamespaceConfig);

        // Tried this just in case the UCN upload is happening in background ...
        //Thread.sleep(10_000);

        IMap<String, String> map = hz.getMap(MAP_NAME);

        // ---- Build Jet pipeline ----
        Pipeline p = Pipeline.create();

        p.readFrom(Sources.mapJournal(
                                MAP_NAME,
                                JournalInitialPosition.START_FROM_OLDEST,
                                new PipelineHelpers.LoggableEventProjection(),
                                new PipelineHelpers.AddedAndUpdatedEventsPredicate()
                        )
                )
                .withIngestionTimestamps()
                .writeTo(Sinks.logger());

        JobConfig jc = new JobConfig();
        jc.addPackage("org.nfcu");
        //jc.addClass(PipelineHelpers.class); // include or not - makes no difference
        jc.setName("MapJournalWithProjectionAndPredicate");

        // This new method is introduced in 5.6
        jc.setUserCodeNamespace(UCN_NAMESPACE);
        Job j = hz.getJet().newJob(p, jc);
        System.out.println("Submitted " + j.getId() + " " + j.getName());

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

