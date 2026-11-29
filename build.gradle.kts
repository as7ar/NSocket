import io.github.fassionfruit.gradle.NativeBuildSystem

plugins {
    kotlin("jvm") version "2.4.21"
    id("io.github.fassionfruit") version "0.5.2"
}

group = "io.github.asxar"
version = "0.1.0"

repositories {
    mavenCentral()
}

dependencies {
    implementation("io.github.fassionfruit:core:0.5.0")
    implementation("io.github.fassionfruit:api:0.5.0")

    testImplementation(kotlin("test"))
}

kotlin {
    jvmToolchain(25)
}

tasks.test {
    useJUnitPlatform()
}

tasks.named("fassionfruitNativeBuild") {
    mustRunAfter("processTestResources")
}

fassionfruit {
    native {
        sourceDirectory.set(layout.projectDirectory)

        build {
            system.set(NativeBuildSystem.CARGO)
            profile.set("Release")
        }
    }
}
