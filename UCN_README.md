## Open Issue with User Code Namespaces

Code is currently tested using Hazelcast Enterprise 5.5.8.   It is assumed that
HZ_LICENSEKEY env variable is set; alternately key can be set in the hazelcast.xml 
file but not doing that here since it's being checked in to GitHub.

My testing has been in Intelli/J but doesn't need that environment to run.

# To reproduce 
Start up a Hazelcast member using 
   hz start -c src/main/resources/hazelcast.xml

Then execute MapJournalWithProjectionAndPredicate

That class will connect to the member, upload the PipelineHelpers class via User Code 
Namespace feature, and submit a job.  The job uses Predicate and Projection functions
that are defined in the PipelineHelpers class. 

(Note that HazelcastMapJournalToKafka and Main classes are for a different use case
and not relevant to this issue) 

# Expected result:  
it should work (pipeline will log ADD and UPDATE changes made to the map)

# Actual result:  
com.hazelcast.jet.JetException: The projection or predicate classes are not known to IMDG. 
It's not enough to add them to the job class path, they must be deployed using User code deployment: 
com.hazelcast.nio.serialization.HazelcastSerializationException: 
java.lang.ClassNotFoundException: org.nfcu.PipelineHelpers$AddedAndUpdatedEventsPredicate

Aside from not working, the error message has the following issues:
- Reference to IMDG is outdated; perhaps say 'Hazelcast Members' instead 
- Reference to User Code Deployment is outdated; should be User Code Namespaces
- It is not (AFAIK) a requirement to use UCN/UCD, having classes on member classpath should always work
- (Perhaps it should say 'not enough to add them to the JobConfig', which is accurate)
