package org.example;

import org.example.streams.InteractiveQueryExample;
import org.example.streams.ProductCatalogExample;
import org.example.streams.SimpleKafkaStreamsExample;
import org.example.streams.WordCountStateStore;

public class Main {
    public static void main(String[] args) throws InterruptedException {
//        UserSegmentKeyTransformer transformer = new UserSegmentKeyTransformer();
//        transformer.startSegmentKeyTransformer();
        SimpleKafkaStreamsExample simpleKafkaStreamsExample = new SimpleKafkaStreamsExample();
        simpleKafkaStreamsExample.startStreamsExample();
//        WordCountStateStore wordCountStateStore = new WordCountStateStore();
//        wordCountStateStore.startStateStoreExample();
//        SalesCountProcessorAPI salesCountProcessorAPI = new SalesCountProcessorAPI();
//        salesCountProcessorAPI.startSalesCountProcessorAPIString();
//        ProductCatalogExample productCatalogExample = new ProductCatalogExample();
//        productCatalogExample.startProductCatalogExample();
//        InteractiveQueryExample interactiveQueryExample = new InteractiveQueryExample();
//        interactiveQueryExample.startInteractiveQueryExample();
    }
}