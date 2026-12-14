/*
Copyright 2026 CodeNotary, Inc. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package io.codenotary.immudb4j;

import com.google.protobuf.ByteString;
import io.codenotary.immudb.ImmudbProto;
import io.codenotary.immudb4j.crypto.HTree;
import io.codenotary.immudb4j.exceptions.VerificationException;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.util.Arrays;
import java.util.List;

public class VerifiedTxByIdBindingTest {

    private static final long TX_ID = 7;

    private static ImmudbProto.TxEntry entry(String key) {
        byte[] hv = new byte[32];
        Arrays.fill(hv, (byte) key.length());
        return ImmudbProto.TxEntry.newBuilder()
                .setKey(ByteString.copyFromUtf8(key))
                .setHValue(ByteString.copyFrom(hv))
                .setVLen(key.length())
                .build();
    }

    private static ImmudbProto.Tx tx(long id, long ts, List<ImmudbProto.TxEntry> entries) throws Exception {
        byte[][] digests = new byte[entries.size()][];
        for (int i = 0; i < entries.size(); i++) {
            digests[i] = TxEntry.valueOf(entries.get(i)).digestFor(1);
        }
        HTree htree = new HTree(entries.size());
        htree.buildWith(digests);

        ImmudbProto.TxHeader header = ImmudbProto.TxHeader.newBuilder()
                .setVersion(1)
                .setId(id)
                .setPrevAlh(ByteString.copyFrom(new byte[32]))
                .setTs(ts)
                .setNentries(entries.size())
                .setEH(ByteString.copyFrom(htree.root()))
                .setBlTxId(0)
                .setBlRoot(ByteString.copyFrom(new byte[32]))
                .build();

        return ImmudbProto.Tx.newBuilder().setHeader(header).addAllEntries(entries).build();
    }

    private static final List<ImmudbProto.TxEntry> HONEST = Arrays.asList(entry("k1"), entry("k22"));

    private static TxHeader proven() throws Exception {
        return TxHeader.valueOf(tx(TX_ID, 100, HONEST).getHeader());
    }

    @Test
    public void acceptsHonestTx() throws Exception {
        Tx tx = ImmuClient.verifiedTxFrom(tx(TX_ID, 100, HONEST), TX_ID, proven());
        Assert.assertEquals(tx.getEntries().size(), 2);
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsForgedEntryWithRecomputedEh() throws Exception {
        ImmuClient.verifiedTxFrom(tx(TX_ID, 100, Arrays.asList(entry("evil"), entry("k22"))), TX_ID, proven());
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsInjectedEntry() throws Exception {
        ImmuClient.verifiedTxFrom(tx(TX_ID, 100, Arrays.asList(entry("k1"), entry("k22"), entry("x"))), TX_ID, proven());
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsForgedTimestamp() throws Exception {
        ImmuClient.verifiedTxFrom(tx(TX_ID, 101, HONEST), TX_ID, proven());
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsOtherTxId() throws Exception {
        ImmudbProto.Tx other = tx(TX_ID + 1, 100, HONEST);
        ImmuClient.verifiedTxFrom(other, TX_ID, TxHeader.valueOf(other.getHeader()));
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsEntryCountMismatch() throws Exception {
        ImmudbProto.Tx honest = tx(TX_ID, 100, HONEST);
        ImmuClient.verifiedTxFrom(honest.toBuilder().removeEntries(1).build(), TX_ID, proven());
    }

    @Test(expectedExceptions = VerificationException.class)
    public void rejectsEmptyReply() throws Exception {
        ImmuClient.verifiedTxFrom(ImmudbProto.Tx.getDefaultInstance(), TX_ID, proven());
    }
}
