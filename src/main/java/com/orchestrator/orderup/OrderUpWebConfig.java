package com.orchestrator.orderup;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.ViewControllerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Spring Boot's welcome-page handling only covers the context root, so /orderup and
 * /orderup/ would 404 while /orderup/index.html works. These redirects make the friendly
 * URL land on the board.
 */
@Configuration
public class OrderUpWebConfig implements WebMvcConfigurer {

    @Override
    public void addViewControllers(ViewControllerRegistry registry) {
        registry.addRedirectViewController("/orderup", "/orderup/index.html");
        registry.addRedirectViewController("/orderup/", "/orderup/index.html");
    }
}
