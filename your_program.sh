
#!/bin/sh

# Build and run the Java Redis-compatible database server.

set -e

# Navigate to the project directory
cd "$(dirname "$0")"

# Build the project using Maven
mvn -q -B package -Ddir=/tmp/redis-java-build

# Start the Redis server
exec java --enable-preview -jar /tmp/redis-java-build/codecrafters-redis.jar "$@"
