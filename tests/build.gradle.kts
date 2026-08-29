plugins {
    `java-library`
}

dependencies {
    api(project(":storage"))
    api(project(":broker"))
    api(project(":client"))

    testImplementation("org.testcontainers:junit-jupiter:1.20.3")
    testImplementation("org.testcontainers:kafka:1.20.3")
}
