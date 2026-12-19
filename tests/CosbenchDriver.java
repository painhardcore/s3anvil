package com.intel.cosbench.driver.handler;

import com.intel.cosbench.api.S3Stor.S3StorageFactory;
import com.intel.cosbench.driver.service.COSBAuthAPIService;
import com.intel.cosbench.driver.service.COSBDriverServiceFactory;
import com.intel.cosbench.driver.service.COSBStorageAPIService;
import com.intel.cosbench.protocol.Response;
import com.intel.cosbench.service.DriverService;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import javax.servlet.ServletInputStream;
import org.apache.catalina.connector.Request;
import org.codehaus.jackson.map.ObjectMapper;

public class CosbenchDriver {
    public static void main(String[] args) throws Exception {
        COSBStorageAPIService storage = new COSBStorageAPIService();
        storage.setFactories(List.of(new S3StorageFactory()));
        COSBDriverServiceFactory factory = new COSBDriverServiceFactory();
        factory.setAuthAPIs(new COSBAuthAPIService());
        factory.setStorageAPIs(storage);
        factory.init();
        DriverService driver = factory.getDriverService();
        SubmitHandler submit = new SubmitHandler();
        submit.setDriver(driver);
        Map<String, MissionHandler> missions = Map.of(
            "login", new LoginHandler(), "launch", new LaunchHandler(),
            "query", new QueryHandler(), "close", new CloseHandler(), "abort", new AbortHandler());
        missions.values().forEach(handler -> handler.setDriver(driver));
        ObjectMapper mapper = new ObjectMapper();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/driver/i/", exchange -> {
            try {
                String path = exchange.getRequestURI().getPath();
                String command = path.substring("/driver/i/".length(), path.lastIndexOf('.'));
                AbstractCommandHandler handler = command.equals("submit") ? submit : missions.get(command);
                Request request = new Request() {
                    public ServletInputStream getInputStream() {
                        return new ServletInputStream() {
                            public int read() throws IOException { return exchange.getRequestBody().read(); }
                        };
                    }
                };
                Response reply = handler.process(request, null);
                byte[] body = mapper.writeValueAsBytes(reply);
                exchange.sendResponseHeaders(reply.getCode(), body.length);
                exchange.getResponseBody().write(body);
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        java.nio.file.Files.writeString(java.nio.file.Path.of("port"), Integer.toString(server.getAddress().getPort()));
    }
}
