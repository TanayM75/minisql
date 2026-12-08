package com.tanay.minisql.storage;

import com.tanay.minisql.model.RecordCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.IntConsumer;

/**
 * Disk-backed B+Tree over 4096-byte {@link Pager} pages supporting:
 * <ul>
 *   <li>Point lookup ({@link #get})</li>
 *   <li>Insert &amp; update ({@link #put}) with byte-size balanced leaf &amp; internal node splits</li>
 *   <li>Delete ({@link #delete})</li>
 *   <li>Leaf-linked ordered scans ({@link #scanAll}, {@link #rangeScan}) with cycle &amp; row caps</li>
 *   <li>Persisted root page updates and cycle-safe full page reclamation ({@link #freeAllPages})</li>
 * </ul>
 * Keys are compared in unsigned lexicographical byte order ({@link Arrays#compareUnsigned}).
 */
public final class BTree {

    public static final byte NODE_LEAF = 1;
    public static final byte NODE_INTERNAL = 2;

    public static final int MAX_KEY_BYTES = RecordCodec.MAX_KEY_BYTES;
    public static final int MAX_VALUE_BYTES = RecordCodec.MAX_RECORD_BYTES;
    public static final int MAX_SCAN_ENTRIES = 100_000;

    private static final int LEAF_HEADER_SIZE = 12;     // type(1)+res(1)+count(2)+next(4)+prev(4)
    private static final int INTERNAL_HEADER_SIZE = 8;  // type(1)+res(1)+count(2)+child0(4)
    private static final int MAX_LEAF_ENTRIES = (Page.PAGE_SIZE - LEAF_HEADER_SIZE) / 5;
    private static final int MAX_INTERNAL_KEYS = (Page.PAGE_SIZE - INTERNAL_HEADER_SIZE) / 7;
    private static final int MAX_TREE_HEIGHT = 32;

    public record Entry(byte[] key, byte[] value) {
        public Entry {
            key = key.clone();
            value = value.clone();
        }

        @Override
        public byte[] key() {
            return key.clone();
        }

        @Override
        public byte[] value() {
            return value.clone();
        }
    }

    private record SplitResult(byte[] promotedKey, int rightPageId) {
    }

    private record PutResult(boolean inserted, SplitResult split) {
    }

    private final Pager pager;
    private int rootPageId;
    private final IntConsumer onRootChange;

    public BTree(Pager pager, int rootPageId) {
        this(pager, rootPageId, null);
    }

    public BTree(Pager pager, int rootPageId, IntConsumer onRootChange) {
        this.pager = Objects.requireNonNull(pager, "pager must not be null");
        if (rootPageId <= 0) {
            throw new IllegalArgumentException("rootPageId must be > 0, got " + rootPageId);
        }
        this.rootPageId = rootPageId;
        this.onRootChange = onRootChange;
    }

    /**
     * Allocates and initializes a brand-new empty leaf root page and returns a {@link BTree} on it.
     */
    public static BTree create(Pager pager, IntConsumer onRootChange) throws IOException {
        Page root = pager.allocatePage();
        initEmptyLeaf(root);
        return new BTree(pager, root.pageId(), onRootChange);
    }

    public int rootPageId() {
        return rootPageId;
    }

    /**
     * Point lookup in O(log N) page reads. Returns {@code null} if key is absent.
     */
    public byte[] get(byte[] key) throws IOException {
        validateKey(key);
        int pageId = findLeafPageId(key);
        LeafNode leaf = readLeaf(pager.getPage(pageId));
        int idx = binarySearchLeaf(leaf.entries, key);
        if (idx >= 0) {
            return leaf.entries.get(idx).value();
        }
        return null;
    }

    /**
     * Inserts or updates a key-value pair, splitting leaf and internal nodes as needed.
     *
     * @return {@code true} if a new key was inserted, {@code false} if an existing key was updated.
     */
    public boolean put(byte[] key, byte[] value) throws IOException {
        validateKey(key);
        validateValue(value);

        PutResult res = putRecursive(rootPageId, key, value, 0);
        if (res.split != null) {
            Page newRootPage = pager.allocatePage();
            InternalNode newRoot = new InternalNode(
                    rootPageId,
                    new ArrayList<>(List.of(res.split.promotedKey)),
                    new ArrayList<>(List.of(res.split.rightPageId)));
            writeInternal(newRootPage, newRoot);
            this.rootPageId = newRootPage.pageId();
            if (onRootChange != null) {
                onRootChange.accept(this.rootPageId);
            }
        }
        return res.inserted;
    }

    /**
     * Deletes a key if present. Returns {@code true} if removed, {@code false} if not found.
     */
    public boolean delete(byte[] key) throws IOException {
        validateKey(key);
        int leafId = findLeafPageId(key);
        Page leafPage = pager.getPage(leafId);
        LeafNode leaf = readLeaf(leafPage);
        int idx = binarySearchLeaf(leaf.entries, key);
        if (idx < 0) {
            return false;
        }
        leaf.entries.remove(idx);
        writeLeaf(leafPage, leaf);
        return true;
    }

    /**
     * Scans all entries in sorted key order via the leaf linked list.
     */
    public List<Entry> scanAll() throws IOException {
        return rangeScan(null, null);
    }

    /**
     * Ordered range scan returning entries where {@code startInclusive <= key <= endInclusive}.
     * Either bound may be {@code null} for an open-ended scan.
     */
    public List<Entry> rangeScan(byte[] startInclusive, byte[] endInclusive) throws IOException {
        return rangeScan(startInclusive, endInclusive, MAX_SCAN_ENTRIES);
    }

    /**
     * Ordered range scan bounded by {@code maxEntries} with leaf-chain cycle detection.
     */
    public List<Entry> rangeScan(byte[] startInclusive, byte[] endInclusive, int maxEntries) throws IOException {
        if (startInclusive != null) {
            validateKey(startInclusive);
        }
        if (endInclusive != null) {
            validateKey(endInclusive);
        }
        if (startInclusive != null && endInclusive != null
                && Arrays.compareUnsigned(startInclusive, endInclusive) > 0) {
            return List.of();
        }

        int leafId = (startInclusive == null) ? findLeftmostLeafPageId() : findLeafPageId(startInclusive);
        List<Entry> results = new ArrayList<>();
        Set<Integer> visitedLeaves = new HashSet<>();

        while (leafId != 0) {
            if (!visitedLeaves.add(leafId)) {
                throw new IOException("Corrupt B+Tree: cycle detected in leaf chain at page " + leafId);
            }
            LeafNode leaf = readLeaf(pager.getPage(leafId));
            for (Entry e : leaf.entries) {
                byte[] k = e.key;
                if (startInclusive != null && Arrays.compareUnsigned(k, startInclusive) < 0) {
                    continue;
                }
                if (endInclusive != null && Arrays.compareUnsigned(k, endInclusive) > 0) {
                    return results;
                }
                if (results.size() >= maxEntries) {
                    throw new IOException("B+Tree scan exceeded maximum row limit of " + maxEntries);
                }
                results.add(e);
            }
            leafId = leaf.nextLeafPageId;
        }
        return results;
    }

    /**
     * Computes current B+Tree height (1 for leaf-only root).
     */
    public int height() throws IOException {
        int pageId = rootPageId;
        int depth = 1;
        while (depth <= MAX_TREE_HEIGHT) {
            Page page = pager.getPage(pageId);
            byte type = page.getByte(0);
            if (type == NODE_LEAF) {
                return depth;
            }
            if (type != NODE_INTERNAL) {
                throw new IOException("Corrupt B+Tree node type: " + type);
            }
            InternalNode node = readInternal(page);
            pageId = node.child0PageId;
            depth++;
        }
        throw new IOException("B+Tree height exceeds maximum of " + MAX_TREE_HEIGHT);
    }

    /**
     * Frees every page owned by this B+Tree back to the {@link Pager} free list,
     * rejecting cyclic or shared-node corruption.
     */
    public void freeAllPages() throws IOException {
        Set<Integer> visited = new HashSet<>();
        freeRecursive(rootPageId, 0, visited);
    }

    private void freeRecursive(int pageId, int depth, Set<Integer> visited) throws IOException {
        if (depth > MAX_TREE_HEIGHT) {
            throw new IOException("B+Tree height exceeded during free");
        }
        if (pageId <= 0 || pageId >= pager.pageCount()) {
            throw new IOException("Corrupt B+Tree: invalid pageId " + pageId + " during free");
        }
        if (!visited.add(pageId)) {
            throw new IOException("Corrupt B+Tree: cycle or shared node detected at page " + pageId);
        }
        Page page = pager.getPage(pageId);
        byte type = page.getByte(0);
        if (type == NODE_INTERNAL) {
            InternalNode node = readInternal(page);
            freeRecursive(node.child0PageId, depth + 1, visited);
            for (int childId : node.rightChildPageIds) {
                freeRecursive(childId, depth + 1, visited);
            }
        } else if (type != NODE_LEAF) {
            throw new IOException("Corrupt B+Tree node type " + type + " on page " + pageId);
        }
        pager.freePage(pageId);
    }

    // ==================== Internal Tree Operations ====================

    private PutResult putRecursive(int pageId, byte[] key, byte[] value, int depth) throws IOException {
        if (depth > MAX_TREE_HEIGHT) {
            throw new IOException("B+Tree height exceeds maximum of " + MAX_TREE_HEIGHT);
        }
        Page page = pager.getPage(pageId);
        byte type = page.getByte(0);

        if (type == NODE_LEAF) {
            LeafNode leaf = readLeaf(page);
            int idx = binarySearchLeaf(leaf.entries, key);
            boolean inserted;
            if (idx >= 0) {
                leaf.entries.set(idx, new Entry(key, value));
                inserted = false;
            } else {
                leaf.entries.add(-(idx + 1), new Entry(key, value));
                inserted = true;
            }

            if (leafSerializedSize(leaf.entries) <= Page.PAGE_SIZE) {
                writeLeaf(pager.getPage(pageId), leaf);
                return new PutResult(inserted, null);
            }

            // Pick byte-size valid split index BEFORE allocating or mutating any page.
            int splitIdx = findLeafSplitIndex(leaf.entries);
            List<Entry> leftEntries = new ArrayList<>(leaf.entries.subList(0, splitIdx));
            List<Entry> rightEntries = new ArrayList<>(leaf.entries.subList(splitIdx, leaf.entries.size()));
            int oldNext = leaf.nextLeafPageId;

            if (oldNext != 0) {
                Page oldNextCheck = pager.getPage(oldNext);
                if (oldNextCheck.getByte(0) != NODE_LEAF) {
                    throw new IOException(
                            "Corrupt B+Tree: nextLeafPageId " + oldNext + " is not a leaf node");
                }
            }

            Page rightPage = pager.allocatePage();
            int rightPageId = rightPage.pageId();

            LeafNode leftNode = new LeafNode(leftEntries, rightPageId, leaf.prevLeafPageId);
            LeafNode rightNode = new LeafNode(rightEntries, oldNext, pageId);

            // Re-fetch through Pager so neither page can be a detached evicted reference.
            writeLeaf(pager.getPage(pageId), leftNode);
            writeLeaf(pager.getPage(rightPageId), rightNode);

            if (oldNext != 0) {
                Page oldNextPage = pager.getPage(oldNext);
                oldNextPage.putInt(8, rightPageId); // update prevLeafPageId
            }

            byte[] promotedKey = rightEntries.get(0).key();
            return new PutResult(inserted, new SplitResult(promotedKey, rightPageId));
        }

        if (type == NODE_INTERNAL) {
            InternalNode node = readInternal(page);
            int childSlot = findChildSlot(node.keys, key);
            int childPageId = (childSlot == 0)
                    ? node.child0PageId
                    : node.rightChildPageIds.get(childSlot - 1);

            PutResult childRes = putRecursive(childPageId, key, value, depth + 1);
            if (childRes.split == null) {
                return childRes;
            }

            node.keys.add(childSlot, childRes.split.promotedKey);
            node.rightChildPageIds.add(childSlot, childRes.split.rightPageId);

            if (internalSerializedSize(node.keys) <= Page.PAGE_SIZE) {
                writeInternal(pager.getPage(pageId), node);
                return new PutResult(childRes.inserted, null);
            }

            // Pick byte-size valid split index BEFORE allocating or mutating any page.
            int mid = findInternalSplitIndex(node.keys);
            byte[] promotedKey = node.keys.get(mid);

            List<byte[]> leftKeys = new ArrayList<>(node.keys.subList(0, mid));
            List<Integer> leftRightChildren = new ArrayList<>(node.rightChildPageIds.subList(0, mid));

            int rightChild0 = node.rightChildPageIds.get(mid);
            List<byte[]> rightKeys = new ArrayList<>(node.keys.subList(mid + 1, node.keys.size()));
            List<Integer> rightRightChildren =
                    new ArrayList<>(node.rightChildPageIds.subList(mid + 1, node.rightChildPageIds.size()));

            Page rightPage = pager.allocatePage();
            int rightPageId = rightPage.pageId();
            writeInternal(pager.getPage(pageId), new InternalNode(node.child0PageId, leftKeys, leftRightChildren));
            writeInternal(pager.getPage(rightPageId), new InternalNode(rightChild0, rightKeys, rightRightChildren));

            return new PutResult(childRes.inserted, new SplitResult(promotedKey, rightPageId));
        }

        throw new IOException("Corrupt B+Tree node type " + type + " on page " + pageId);
    }

    private int findLeafPageId(byte[] key) throws IOException {
        int pageId = rootPageId;
        int depth = 0;
        while (depth <= MAX_TREE_HEIGHT) {
            Page page = pager.getPage(pageId);
            byte type = page.getByte(0);
            if (type == NODE_LEAF) {
                return pageId;
            }
            if (type != NODE_INTERNAL) {
                throw new IOException("Corrupt B+Tree node type " + type + " on page " + pageId);
            }
            InternalNode node = readInternal(page);
            int slot = findChildSlot(node.keys, key);
            pageId = (slot == 0) ? node.child0PageId : node.rightChildPageIds.get(slot - 1);
            depth++;
        }
        throw new IOException("B+Tree height exceeded during lookup");
    }

    private int findLeftmostLeafPageId() throws IOException {
        int pageId = rootPageId;
        int depth = 0;
        while (depth <= MAX_TREE_HEIGHT) {
            Page page = pager.getPage(pageId);
            byte type = page.getByte(0);
            if (type == NODE_LEAF) {
                return pageId;
            }
            if (type != NODE_INTERNAL) {
                throw new IOException("Corrupt B+Tree node type " + type + " on page " + pageId);
            }
            InternalNode node = readInternal(page);
            pageId = node.child0PageId;
            depth++;
        }
        throw new IOException("B+Tree height exceeded during scan");
    }

    // ==================== Serialization & Validated Split Finding ====================

    private static void initEmptyLeaf(Page page) {
        page.zero();
        page.putByte(0, NODE_LEAF);
        page.putShort(2, (short) 0);
        page.putInt(4, 0);
        page.putInt(8, 0);
    }

    private LeafNode readLeaf(Page page) throws IOException {
        ByteBuffer buf = page.readBuffer();
        byte type = buf.get();
        if (type != NODE_LEAF) {
            throw new IOException("Expected leaf node on page " + page.pageId() + ", got " + type);
        }
        buf.get(); // reserved
        int count = buf.getShort() & 0xFFFF;
        int nextLeaf = buf.getInt();
        int prevLeaf = buf.getInt();

        if (count > MAX_LEAF_ENTRIES) {
            throw new IOException("Corrupt leaf entry count " + count + " on page " + page.pageId());
        }
        int totalPages = pager.pageCount();
        if (nextLeaf < 0 || nextLeaf >= totalPages || nextLeaf == page.pageId()) {
            throw new IOException("Corrupt leaf nextLeafPageId " + nextLeaf + " on page " + page.pageId());
        }
        if (prevLeaf < 0 || prevLeaf >= totalPages || prevLeaf == page.pageId()) {
            throw new IOException("Corrupt leaf prevLeafPageId " + prevLeaf + " on page " + page.pageId());
        }

        List<Entry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (buf.remaining() < 2) {
                throw new IOException("Truncated leaf key length on page " + page.pageId());
            }
            int kLen = buf.getShort() & 0xFFFF;
            if (kLen == 0 || kLen > MAX_KEY_BYTES || buf.remaining() < kLen + 2) {
                throw new IOException("Corrupt leaf key length " + kLen + " on page " + page.pageId());
            }
            byte[] k = new byte[kLen];
            buf.get(k);
            int vLen = buf.getShort() & 0xFFFF;
            if (vLen > MAX_VALUE_BYTES || buf.remaining() < vLen) {
                throw new IOException("Corrupt leaf value length " + vLen + " on page " + page.pageId());
            }
            byte[] v = new byte[vLen];
            buf.get(v);
            entries.add(new Entry(k, v));
        }
        return new LeafNode(entries, nextLeaf, prevLeaf);
    }

    private static void writeLeaf(Page page, LeafNode node) {
        int size = leafSerializedSize(node.entries);
        if (size > Page.PAGE_SIZE) {
            throw new IllegalStateException("Leaf node exceeds page capacity: " + size);
        }
        page.zero();
        ByteBuffer buf = page.writeBuffer();
        buf.put(NODE_LEAF);
        buf.put((byte) 0);
        buf.putShort((short) node.entries.size());
        buf.putInt(node.nextLeafPageId);
        buf.putInt(node.prevLeafPageId);
        for (Entry e : node.entries) {
            buf.putShort((short) e.key.length);
            buf.put(e.key);
            buf.putShort((short) e.value.length);
            buf.put(e.value);
        }
    }

    private InternalNode readInternal(Page page) throws IOException {
        ByteBuffer buf = page.readBuffer();
        byte type = buf.get();
        if (type != NODE_INTERNAL) {
            throw new IOException("Expected internal node on page " + page.pageId() + ", got " + type);
        }
        buf.get(); // reserved
        int count = buf.getShort() & 0xFFFF;
        int child0 = buf.getInt();

        if (count == 0 || count > MAX_INTERNAL_KEYS) {
            throw new IOException("Corrupt internal key count " + count + " on page " + page.pageId());
        }
        int totalPages = pager.pageCount();
        if (child0 <= 0 || child0 >= totalPages || child0 == page.pageId()) {
            throw new IOException("Corrupt internal child0PageId " + child0 + " on page " + page.pageId());
        }

        List<byte[]> keys = new ArrayList<>(count);
        List<Integer> rightChildren = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (buf.remaining() < 2) {
                throw new IOException("Truncated internal key length on page " + page.pageId());
            }
            int kLen = buf.getShort() & 0xFFFF;
            if (kLen == 0 || kLen > MAX_KEY_BYTES || buf.remaining() < kLen + 4) {
                throw new IOException("Corrupt internal key length " + kLen + " on page " + page.pageId());
            }
            byte[] k = new byte[kLen];
            buf.get(k);
            int rightChild = buf.getInt();
            if (rightChild <= 0 || rightChild >= totalPages || rightChild == page.pageId()) {
                throw new IOException("Corrupt internal childPageId " + rightChild + " on page " + page.pageId());
            }
            keys.add(k);
            rightChildren.add(rightChild);
        }
        return new InternalNode(child0, keys, rightChildren);
    }

    private static void writeInternal(Page page, InternalNode node) {
        int size = internalSerializedSize(node.keys);
        if (size > Page.PAGE_SIZE) {
            throw new IllegalStateException("Internal node exceeds page capacity: " + size);
        }
        page.zero();
        ByteBuffer buf = page.writeBuffer();
        buf.put(NODE_INTERNAL);
        buf.put((byte) 0);
        buf.putShort((short) node.keys.size());
        buf.putInt(node.child0PageId);
        for (int i = 0; i < node.keys.size(); i++) {
            byte[] k = node.keys.get(i);
            buf.putShort((short) k.length);
            buf.put(k);
            buf.putInt(node.rightChildPageIds.get(i));
        }
    }

    private static int leafSerializedSize(List<Entry> entries) {
        int size = LEAF_HEADER_SIZE;
        for (Entry e : entries) {
            size += 4 + e.key.length + e.value.length;
        }
        return size;
    }

    private static int internalSerializedSize(List<byte[]> keys) {
        int size = INTERNAL_HEADER_SIZE;
        for (byte[] k : keys) {
            size += 6 + k.length;
        }
        return size;
    }

    /**
     * Selects the split index in {@code 1..entries.size()-1} where both left and right leaf
     * halves fit within {@link Page#PAGE_SIZE}, minimizing byte-size imbalance.
     */
    private static int findLeafSplitIndex(List<Entry> entries) throws IOException {
        int n = entries.size();
        int[] prefix = new int[n + 1];
        for (int i = 0; i < n; i++) {
            Entry e = entries.get(i);
            prefix[i + 1] = prefix[i] + 4 + e.key.length + e.value.length;
        }
        int totalPayload = prefix[n];

        int bestIdx = -1;
        int bestDiff = Integer.MAX_VALUE;
        for (int split = 1; split < n; split++) {
            int leftSize = LEAF_HEADER_SIZE + prefix[split];
            int rightSize = LEAF_HEADER_SIZE + (totalPayload - prefix[split]);
            if (leftSize <= Page.PAGE_SIZE && rightSize <= Page.PAGE_SIZE) {
                int diff = Math.abs(leftSize - rightSize);
                if (diff < bestDiff) {
                    bestDiff = diff;
                    bestIdx = split;
                }
            }
        }
        if (bestIdx < 0) {
            throw new IOException("Cannot split leaf page: no byte-size valid split point found");
        }
        return bestIdx;
    }

    /**
     * Selects the promoted separator index in {@code 1..keys.size()-2} where both left
     * ({@code 0..mid-1}) and right ({@code mid+1..n-1}) internal nodes are non-empty and fit
     * within {@link Page#PAGE_SIZE}, minimizing byte-size imbalance.
     */
    private static int findInternalSplitIndex(List<byte[]> keys) throws IOException {
        int n = keys.size();
        int[] prefix = new int[n + 1];
        for (int i = 0; i < n; i++) {
            prefix[i + 1] = prefix[i] + 6 + keys.get(i).length;
        }
        int totalPayload = prefix[n];

        int bestMid = -1;
        int bestDiff = Integer.MAX_VALUE;
        for (int mid = 1; mid < n - 1; mid++) {
            int leftSize = INTERNAL_HEADER_SIZE + prefix[mid];
            int rightSize = INTERNAL_HEADER_SIZE + (totalPayload - prefix[mid + 1]);
            if (leftSize <= Page.PAGE_SIZE && rightSize <= Page.PAGE_SIZE) {
                int diff = Math.abs(leftSize - rightSize);
                if (diff < bestDiff) {
                    bestDiff = diff;
                    bestMid = mid;
                }
            }
        }
        if (bestMid < 0) {
            throw new IOException("Cannot split internal page: no byte-size valid split point found");
        }
        return bestMid;
    }

    private static int binarySearchLeaf(List<Entry> entries, byte[] key) {
        int lo = 0;
        int hi = entries.size() - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = Arrays.compareUnsigned(entries.get(mid).key, key);
            if (cmp < 0) {
                lo = mid + 1;
            } else if (cmp > 0) {
                hi = mid - 1;
            } else {
                return mid;
            }
        }
        return -(lo + 1);
    }

    private static int findChildSlot(List<byte[]> keys, byte[] key) {
        int lo = 0;
        int hi = keys.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = Arrays.compareUnsigned(keys.get(mid), key);
            if (cmp <= 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static void validateKey(byte[] key) {
        Objects.requireNonNull(key, "B+Tree key must not be null");
        if (key.length == 0 || key.length > MAX_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "B+Tree key length must be 1.." + MAX_KEY_BYTES + ", got " + key.length);
        }
    }

    private static void validateValue(byte[] value) {
        Objects.requireNonNull(value, "B+Tree value must not be null");
        if (value.length > MAX_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    "B+Tree value length exceeds maximum of " + MAX_VALUE_BYTES + ": " + value.length);
        }
    }

    private static final class LeafNode {
        final List<Entry> entries;
        final int nextLeafPageId;
        final int prevLeafPageId;

        LeafNode(List<Entry> entries, int nextLeafPageId, int prevLeafPageId) {
            this.entries = entries;
            this.nextLeafPageId = nextLeafPageId;
            this.prevLeafPageId = prevLeafPageId;
        }
    }

    private static final class InternalNode {
        final int child0PageId;
        final List<byte[]> keys;
        final List<Integer> rightChildPageIds;

        InternalNode(int child0PageId, List<byte[]> keys, List<Integer> rightChildPageIds) {
            this.child0PageId = child0PageId;
            this.keys = keys;
            this.rightChildPageIds = rightChildPageIds;
        }
    }
}
