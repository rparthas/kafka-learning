plugins {
    `java-library`
}

dependencies {
    api(project(":common"))

    testImplementation("org.assertj:assertj-core:3.26.3")
}
