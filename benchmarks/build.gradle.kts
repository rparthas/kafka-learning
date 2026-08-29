plugins {
    java
    id("me.champeau.jmh") version "0.7.2"
}

dependencies {
    jmh(project(":storage"))
}

jmh {
    includes.set(listOf(".*"))
    warmupIterations.set(2)
    iterations.set(3)
    fork.set(1)
}
