package org.apache.hadoop.hdfs.client.impl;

import io.netty.channel.IoEvent;
import io.netty.channel.IoEventLoop;
import io.netty.channel.IoRegistration;
import io.netty.channel.unix.Buffer;
import io.netty.channel.uring.IoUringIoEvent;
import io.netty.channel.uring.IoUringIoHandle;
import io.netty.channel.uring.IoUringIoOps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;

public class DFSIoUringHelper implements Closeable {

    private static Logger LOG = LoggerFactory.getLogger(DFSIoUringHelper.class);

    private static final byte IORING_OP_READ = 22;

    private short opsId = Short.MIN_VALUE;

    private final Map<Short, CompletableFuture<Integer>> opIdToFuture;
    private final IoRegistration registration;

    public DFSIoUringHelper() throws ExecutionException, InterruptedException {
        this.opIdToFuture = new ConcurrentSkipListMap<>();

        IoEventLoop eventLoop = DFSIoUringSupport.getEventLoop();
        this.registration = eventLoop.register(new Handle(opIdToFuture)).get();
    }

    private static class Handle implements IoUringIoHandle {

        private final Map<Short, CompletableFuture<Integer>> opIdToFuture;

        public Handle(Map<Short, CompletableFuture<Integer>> opIdToFuture) {
            this.opIdToFuture = opIdToFuture;
        }

        @Override
        public void handle(IoRegistration registration, IoEvent ioEvent) {
            IoUringIoEvent event = (IoUringIoEvent) ioEvent;
            byte op = event.opcode();
            int res = event.res();
            short opId = event.data();
            if (op == IORING_OP_READ) {
                LOG.trace("handle(opId={}): got result", opId);
                opIdToFuture.remove(opId).complete(res);
            }
        }

        @Override
        public void close() throws Exception {

        }
    }

    public CompletableFuture<Integer> submitAsyncRead(ByteBuffer buf, int fd, long dataPos) {
        long memoryAddress = Buffer.memoryAddress(buf) + (long)buf.position();
        int length = buf.remaining();
        short opId = nextOpsId();
        IoUringIoOps op = new IoUringIoOps(IORING_OP_READ, (byte) 0 /* flags */, (short) 0 /* ioPrio */, fd,
                dataPos, memoryAddress, length, 0, opId /* data */, (short) 0, (short) 0, 0, 0);
        registration.submit(op);

        CompletableFuture<Integer> future = new CompletableFuture<>();
        opIdToFuture.put(opId, future);

        LOG.trace("submitAsyncRead(opId={}): submitted IORING_OP_READ", opId);
        return future;
    }

    protected final short nextOpsId() {
        short id = opsId++;
        if (id == 0) {
            id = opsId++;
        }
        return id;
    }

    @Override
    public void close() throws IOException {
        registration.cancel();
    }
}
