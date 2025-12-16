package org.nfcu;

import com.hazelcast.core.EntryEventType;
import com.hazelcast.function.FunctionEx;
import com.hazelcast.function.PredicateEx;
import com.hazelcast.map.EventJournalMapEvent;

import java.io.Serializable;

public class PipelineHelpers implements Serializable {
    //
    // Predicates to filter events by type
    //

    public static class AllEventsPredicate
            implements PredicateEx<EventJournalMapEvent<String, String>>, Serializable {

        /**
         * This will return all events (no filtering)
         */
        @Override
        public boolean testEx(EventJournalMapEvent<String, String> event) {
            return true;
        }
    }

    /**
     * Predicate to filter out REMOVED events
     */
    public static class AddedAndUpdatedEventsPredicate
            implements PredicateEx<EventJournalMapEvent<String, String>>, Serializable {

        /** This will filter out 'removed' events */
        @Override
        public boolean testEx(EventJournalMapEvent<String, String> event) {
            return event.getType() == EntryEventType.ADDED
                    || event.getType() == EntryEventType.UPDATED;
        }
    }

    //
    // Projections
    //

    public static class IdentityEventProjection
            implements FunctionEx<EventJournalMapEvent<String, String>, EventJournalMapEvent<String,String>>, Serializable {

        @Override
        public EventJournalMapEvent<String,String> applyEx(EventJournalMapEvent<String, String> event) {
            return event;
        }
    }

    /**
     * Projection to turn journal events into something loggable.
     */
    public static class LoggableEventProjection
            implements FunctionEx<EventJournalMapEvent<String, String>, String>, Serializable {

        @Override
        public String applyEx(EventJournalMapEvent<String, String> event) {
            return String.format(
                    "EVENT type=%s key=%s old=%s new=%s",
                    event.getType(),
                    event.getKey(),
                    event.getOldValue(),
                    event.getNewValue()
            );
        }
    }
}
