package gregor.config;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class JacksonConfiguration {

    @Bean
    public JsonMapperBuilderCustomizer jsonMapperBuilderCustomizer() {
        return jsonMapperBuilder -> jsonMapperBuilder.changeDefaultPropertyInclusion(jsonIncludeValue -> jsonIncludeValue.withValueInclusion(JsonInclude.Include.NON_EMPTY));
    }
}
