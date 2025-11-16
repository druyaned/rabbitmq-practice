#!/bin/zsh
dependency_array=( $(find target/libs -name "*.jar") );

dependencies=target/classes
for x in ${dependency_array[@]}; do
    dependencies="${dependencies}:${x}";
done;

java -cp ${dependencies} druyaned.rabbitmq.${1} "${@:2}";
