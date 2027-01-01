package io.mwone.app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * Prints the index URL once every plugin has started.
 */
@Component
@Order(Ordered.LOWEST_PRECEDENCE)
public class StartupReporter implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StartupReporter.class);

    private final ApplicationContext context;

    public StartupReporter(ApplicationContext context) {
        this.context = context;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (context instanceof WebServerApplicationContext web) {
            int port = web.getWebServer().getPort();
            log.info("mw-in-one is ready. Index: http://localhost:{}/  AI manifest: http://localhost:{}/llms.txt",
                    port, port);
        }
    }
}
