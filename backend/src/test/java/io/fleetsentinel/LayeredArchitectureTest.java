package io.fleetsentinel;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.core.domain.JavaAccess.Predicates.targetOwner;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.containAnyMethodsThat;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.implement;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.simpleNameEndingWith;
import static com.tngtech.archunit.core.domain.properties.CanBeAnnotated.Predicates.annotatedWith;
import static com.tngtech.archunit.core.domain.properties.CanBeAnnotated.Predicates.metaAnnotatedWith;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.methods;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.properties.CanBeAnnotated;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import java.lang.annotation.Annotation;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Controller;
import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.RequestMapping;

/** Both Spring executables run these rules against their own production classes, including domain JARs. */
class LayeredArchitectureTest {
    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("io.fleetsentinel.api", "io.fleetsentinel.ingestion");

    // Signaling puts its HTTP controller and application service in the same package.
    private static final DescribedPredicate<JavaClass> CONTROLLER = annotated(Controller.class).forSubtype();
    private static final DescribedPredicate<JavaClass> APPLICATION = resideInAnyPackage("..application..")
            .or(annotated(Service.class));
    private static final DescribedPredicate<JavaClass> INBOUND = resideInAnyPackage("..web..", "..messaging.consumer..")
            .or(CONTROLLER).or(implement(MqttCallback.class))
            .or(containAnyMethodsThat(annotated(KafkaListener.class)));
    private static final DescribedPredicate<JavaClass> REPOSITORY = resideInAnyPackage("..repository..")
            .or(simpleNameEndingWith("Repository")).or(annotated(Repository.class));
    private static final DescribedPredicate<JavaClass> DATABASE = resideInAnyPackage("org.springframework.jdbc..",
            "org.springframework.data..", "java.sql..", "javax.sql..", "jakarta.persistence..", "org.hibernate..");

    private static DescribedPredicate<CanBeAnnotated> annotated(Class<? extends Annotation> annotation) {
        return annotatedWith(annotation).or(metaAnnotatedWith(annotation));
    }

    @Test void eachHttpAndKafkaHandlerDelegatesToAnApplicationService() {
        methods().that().areDeclaredInClassesThat(CONTROLLER).and(annotated(RequestMapping.class))
                .or(annotated(KafkaListener.class))
                .should(ArchCondition.from(describe("call an application service", (JavaMethod handler) ->
                        handler.getMethodCallsFromSelf().stream().anyMatch(targetOwner(APPLICATION))
                                || handler.getMethodReferencesFromSelf().stream().anyMatch(targetOwner(APPLICATION)))))
                .check(CLASSES);
    }

    @Test void controllersAndConsumersCannotAccessPersistence() {
        noClasses().that(INBOUND).should().dependOnClassesThat(REPOSITORY.or(DATABASE)).check(CLASSES);
    }

    @Test void controllersNeverPublishOrCallExternalClientsDirectly() {
        noClasses().that(CONTROLLER)
                .should().dependOnClassesThat().resideInAnyPackage("..messaging..", "..storage..", "..client..",
                        "org.springframework.kafka..", "org.apache.kafka..", "org.eclipse.paho..", "software.amazon.awssdk..")
                .check(CLASSES);
    }

    @Test void servicesLeaveHttpDatabaseAndBrokerAccessToOtherLayers() {
        noClasses().that(APPLICATION)
                .should().dependOnClassesThat(INBOUND.or(DATABASE).or(resideInAnyPackage(
                        "org.springframework.web..", "org.springframework.http..", "org.springframework.kafka..",
                        "org.apache.kafka..", "org.eclipse.paho..", "software.amazon.awssdk..")))
                .check(CLASSES);
    }

    @Test void dataTypesDoNotDependOnServicesOrInfrastructure() {
        noClasses().that().resideInAnyPackage("..model..", "..dto..")
                .should().dependOnClassesThat(INBOUND.or(APPLICATION).or(REPOSITORY)
                        .or(resideInAnyPackage("..messaging..", "..storage..", "..client..")))
                .check(CLASSES);
    }

    @Test void repositoriesAndProducersDoNotCallBackIntoServices() {
        noClasses().that(REPOSITORY.or(resideInAnyPackage("..messaging.producer..")))
                .should().dependOnClassesThat(INBOUND.or(APPLICATION))
                .check(CLASSES);
    }
}
