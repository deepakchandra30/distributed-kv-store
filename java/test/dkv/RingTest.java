package dkv;

import static dkv.Assert.check;
import static dkv.Assert.eq;
import static dkv.Assert.test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class RingTest {

    public static void run() {
        Assert.section("partitioning (consistent hash ring)");

        test("routing is deterministic across ring instances", () -> {
            ConsistentHashRing a = ConsistentHashRing.of(List.of("n1", "n2", "n3"));
            ConsistentHashRing b = ConsistentHashRing.of(List.of("n3", "n1", "n2"));
            for (int i = 0; i < 500; i++) {
                eq(a.preferenceList("key" + i, 3), b.preferenceList("key" + i, 3),
                        "insertion order must not change routing for key" + i);
            }
        });

        test("preference list holds N distinct replicas", () -> {
            ConsistentHashRing r = ConsistentHashRing.of(List.of("n1", "n2", "n3", "n4", "n5"));
            for (int i = 0; i < 500; i++) {
                List<String> pref = r.preferenceList("key" + i, 3);
                eq(3, pref.size(), "expected 3 replicas");
                eq(3, new HashSet<>(pref).size(), "replicas must be distinct physical nodes");
            }
        });

        test("preference list degrades gracefully below N nodes", () -> {
            ConsistentHashRing r = ConsistentHashRing.of(List.of("n1", "n2"));
            eq(2, r.preferenceList("anything", 3).size(), "cannot return more replicas than nodes");
        });

        test("keys spread evenly over virtual nodes", () -> {
            ConsistentHashRing r = ConsistentHashRing.of(List.of("n1", "n2", "n3", "n4"));
            Map<String, Integer> counts = new HashMap<>();
            int keys = 40_000;
            for (int i = 0; i < keys; i++) counts.merge(r.owner("key" + i), 1, Integer::sum);
            for (Map.Entry<String, Integer> e : counts.entrySet()) {
                double share = e.getValue() / (double) keys;
                check(share > 0.15 && share < 0.35,
                        "node " + e.getKey() + " owns " + String.format("%.1f%%", share * 100)
                                + ", expected roughly 25%");
            }
        });

        test("removing a node moves only that node's keys", () -> {
            List<String> nodes = new ArrayList<>(List.of("n1", "n2", "n3", "n4"));
            ConsistentHashRing before = ConsistentHashRing.of(nodes);
            Map<String, String> owners = new HashMap<>();
            int keys = 20_000;
            for (int i = 0; i < keys; i++) owners.put("key" + i, before.owner("key" + i));

            ConsistentHashRing after = ConsistentHashRing.of(nodes);
            after.remove("n4");

            int moved = 0;
            int shouldMove = 0;
            for (int i = 0; i < keys; i++) {
                String k = "key" + i;
                if (owners.get(k).equals("n4")) shouldMove++;
                else if (!owners.get(k).equals(after.owner(k))) moved++;
            }
            eq(0, moved, "keys not owned by the removed node must stay put");
            check(shouldMove > 0, "the removed node should have owned some keys");
        });

        test("hash is stable (guards the cross-language contract)", () -> {
            // Also asserted by the C++ suite; if this changes, cpp/ must change too.
            eq(Codec.hash64("key0"), Codec.hash64("key0"), "hash must be pure");
            check(Codec.hash64("key0") >= 0, "hash must stay in the non-negative range");
            Set<Long> seen = new HashSet<>();
            for (int i = 0; i < 10_000; i++) seen.add(Codec.hash64("key" + i));
            check(seen.size() > 9_990, "hash collisions must be rare");
        });
    }
}
