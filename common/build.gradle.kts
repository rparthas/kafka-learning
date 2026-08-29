plugins {
    `java-library`
}

dependencies {
    implementation("org.slf4j:slf4j-api:2.0.16")
    runtimeOnly("ch.qos.logback:logback-classic:1.5.12")

    testImplementation("org.assertj:assertj-core:3.26.3")
}
