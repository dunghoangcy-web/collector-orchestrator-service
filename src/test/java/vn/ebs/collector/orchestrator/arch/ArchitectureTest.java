package vn.ebs.collector.orchestrator.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/** Mirrors crawler-service/facebook-adapter-service's boundary tests (docs/architecture conventions). */
class ArchitectureTest {

    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("vn.ebs.collector.orchestrator");

    @Test
    void domainMustNotDependOnSpringOrOuterLayers() {
        ArchRule rule = noClasses().that().resideInAPackage("..domain..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "org.springframework..",
                        "..application..", "..infrastructure..", "..api..", "..bootstrap..", "..config..");
        rule.check(CLASSES);
    }

    @Test
    void applicationMustNotDependOnInfrastructureApiOrBootstrap() {
        ArchRule rule = noClasses().that().resideInAPackage("..application..")
                .should().dependOnClassesThat().resideInAnyPackage("..infrastructure..", "..api..", "..bootstrap..");
        rule.check(CLASSES);
    }
}
