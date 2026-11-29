/*
 * Licensed to Diennea S.r.l. under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. Diennea S.r.l. licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package herddb.utils;

import java.util.ArrayList;
import java.util.List;

/**
 * Utility for fault injection and code instrumentation.
 *
 * @author enrico.olivelli
 */
public abstract class SystemInstrumentation {

    private SystemInstrumentation() {
    }

    /**
     * Listens only for a given instrumentation point
     */
    public abstract static class SingleInstrumentationPointListener implements InstrumentationPointListener {

        private final String crashpointid;

        public SingleInstrumentationPointListener(String crashpointid) {
            this.crashpointid = crashpointid;
        }

        public abstract void acceptSingle(Object... args) throws Exception;

        @Override
        public final void accept(String crashpointid, Object... args) throws Exception {
            if (crashpointid.equals(this.crashpointid)) {
                acceptSingle(args);
            }
        }

    }

    public interface InstrumentationPointListener {

        void accept(String id, Object... args) throws Exception;
    }
    private static List<InstrumentationPointListener> listeners = null;

    public static void addListener(InstrumentationPointListener l) {
        if (listeners == null) {
            listeners = new ArrayList<>();
        }
        listeners.add(l);
    }

    /**
     * Shared arguments of the no-argument instrumentation point. Being empty it
     * cannot carry any state between calls, so it is safe to share.
     */
    private static final Object[] NO_ARGS = new Object[0];

    /**
     * Reaches an instrumentation point with no arguments. Unlike the varargs
     * overload it does not allocate an empty array on every call, so it can
     * stay on hot paths.
     */
    public static void instrumentationPoint(String crashpointid) {
        notifyListeners(crashpointid, NO_ARGS);
    }

    public static void instrumentationPoint(String crashpointid, Object... args) {
        notifyListeners(crashpointid, args);
    }

    private static void notifyListeners(String crashpointid, Object[] args) {
        if (listeners != null) {
            for (InstrumentationPointListener listener : listeners) {
                try {
                    listener.accept(crashpointid, args);
                } catch (Throwable t) {
                    if (t instanceof RuntimeException) {
                        throw (RuntimeException) t;
                    }
                    throw new RuntimeException(t);
                }
            }
        }
    }

    public static void clear() {
        // lose all hard references to local variables captured by
        // listeners declared inside methods
        listeners = null;
    }
}
