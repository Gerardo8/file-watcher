package com.example.file_watcher;

import io.netty.channel.DefaultEventLoopGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

import java.io.IOException;
import java.nio.file.*;
import java.util.stream.Stream;

public class NettyWatchServiceFlux {

    //private final Path directoryPath;
    private final EventExecutorGroup eventLoopGroup;

    public NettyWatchServiceFlux() {
        //this.directoryPath = Paths.get(directoryPath);
        this.eventLoopGroup = new DefaultEventLoopGroup();
    }

    public Flux<WatchEvent<?>> watchDirectory(String directoryPath) {
        return Flux.create(sink -> {
            try {
                final WatchService watchService = FileSystems.getDefault().newWatchService();
                Paths.get(directoryPath).register(watchService, StandardWatchEventKinds.ENTRY_CREATE,
                        StandardWatchEventKinds.ENTRY_MODIFY);

                // Run the WatchService polling in a Netty event loop
                this.eventLoopGroup.execute(() -> pollDirectoryEvents(watchService, sink));

                // Cleanup when Flux is canceled
                sink.onCancel(() -> {
                    try {
                        watchService.close();
                        this.eventLoopGroup.shutdownGracefully();
                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                });
            } catch (IOException e) {
                sink.error(e);
            }
        }, FluxSink.OverflowStrategy.BUFFER);
    }

    private void pollDirectoryEvents(WatchService watchService, FluxSink<WatchEvent<?>> sink) {
        try {
            while (!sink.isCancelled()) {
                WatchKey key;
                try {
                    key = watchService.take(); // Blocking call, but Netty will handle it in a non-blocking way
                } catch (InterruptedException e) {
                    sink.error(e);
                    return;
                }

                for (WatchEvent<?> event : key.pollEvents()) {
                    if (event.context() != null && !event.context().equals(Path.of(".DS_Store"))) {
                        sink.next(event); // Emit each event to the Flux
                    }
                }

                // Reset key and exit if directory is inaccessible
                boolean valid = key.reset();
                if (!valid) {
                    sink.complete();
                    break;
                }
            }
        } catch (ClosedWatchServiceException e) {
            // WatchService closed due to Flux cancellation or external call
            sink.complete();
        }
    }

    public static void main(String[] args) {
        NettyWatchServiceFlux watcher = new NettyWatchServiceFlux();

        final String path = "/Users/gerardolr8/Desktop/root/nina/home/";
        watcher.watchDirectory(path)
                .doOnNext(event -> System.out.println("File event: " + event.kind() + " - " + event.context()))
                .doOnError(error -> System.err.println("Error: " + error))
                .doOnComplete(() -> System.out.println("File watching completed"))
                .flatMap(watchEvent -> Flux.using(() -> Files.lines(Path.of(path).resolve((Path) watchEvent.context())), Flux::fromStream, Stream::close)
                        .index()
                )
                .doOnNext(System.out::println)
                .subscribe();
    }
}
