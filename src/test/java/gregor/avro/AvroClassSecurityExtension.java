package gregor.avro;

import org.apache.avro.util.ClassSecurityValidator;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.springframework.context.support.GenericApplicationContext;

final class AvroClassSecurityExtension implements BeforeAllCallback, AfterAllCallback {

    private ClassSecurityValidator.ClassSecurityPredicate previousClassSecurityPredicate;

    @Override
    public void beforeAll(@NonNull ExtensionContext extensionContext) {
        this.previousClassSecurityPredicate = ClassSecurityValidator.getGlobal();
        try (GenericApplicationContext genericApplicationContext = new GenericApplicationContext()) {
            new AvroClassSecurityInitializer().initialize(genericApplicationContext);
        }
    }

    @Override
    public void afterAll(@NonNull ExtensionContext extensionContext) {
        ClassSecurityValidator.setGlobal(this.previousClassSecurityPredicate);
    }
}
