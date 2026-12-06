package io.github.azabaga.offer.http;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@OpenAPIDefinition(info = @Info(title = "Offer Service", version = "0.1.0",
        description = "Active upcoming sporting events, markets and outcomes"))
class OpenApiConfiguration {
}
