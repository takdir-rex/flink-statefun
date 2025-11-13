/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package example.flinkdatastream;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.statefun.flink.core.StatefulFunctionsConfig;
import org.apache.flink.statefun.flink.core.message.MessageFactoryType;
import org.apache.flink.statefun.flink.core.message.RoutableMessage;
import org.apache.flink.statefun.flink.core.message.RoutableMessageBuilder;
import org.apache.flink.statefun.flink.datastream.StatefulFunctionBuilder;
import org.apache.flink.statefun.flink.datastream.StatefulFunctionDataStreamBuilder;
import org.apache.flink.statefun.flink.datastream.StatefulFunctionEgressStreams;
import org.apache.flink.statefun.sdk.FunctionType;
import org.apache.flink.statefun.sdk.io.EgressIdentifier;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.net.URI;
import java.time.Duration;

/**
 * Skeleton for a Flink DataStream Job.
 *
 * <p>For a tutorial how to write a Flink application, check the
 * tutorials and examples on the <a href="https://flink.apache.org">Flink Website</a>.
 *
 * <p>To package your application into a JAR file for execution, run
 * 'mvn clean package' on the command line.
 *
 * <p>If you change the name of the main class (with the public static void main(String[] args))
 * method, change the respective entry in the POM.xml file (simply search for 'mainClass').
 */
public class DataStreamJob {

	public static final FunctionType GREET = new FunctionType("example", "greet");
    public static final FunctionType GREET2 = new FunctionType("example", "greet2");
	public static final FunctionType REMOTE_GREET = new FunctionType("example", "remote-greet2");
	public static final FunctionType REMOTE_GREET_ASYNC = new FunctionType("example", "remote-greet-async");
	public static final EgressIdentifier<String> GREETINGS = new EgressIdentifier<>("example", "greetings", String.class);
    public static final EgressIdentifier<String> GREETINGS2 = new EgressIdentifier<>("example", "greetings2", String.class);

	public static void main(String[] args) throws Exception {


//		final StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
//		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        Configuration conf = new Configuration();
        conf.setInteger("taskmanager.numberOfTaskSlots", 1);
        conf.setInteger("local.number-taskmanager", 4); // for testing more than 1 task manager
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
        env.setParallelism(2);
        env.disableOperatorChaining();

		StatefulFunctionsConfig statefunConfig = StatefulFunctionsConfig.fromEnvironment(env);
		statefunConfig.setFactoryType(MessageFactoryType.WITH_KRYO_PAYLOADS);

		DataStream<String> names = env.fromElements("A", "B", "C", "D");

		DataStream<RoutableMessage> namesIngress =
				names.map(name ->
						RoutableMessageBuilder.builder()
								.withTargetAddress(GREET, name)
								.withMessageBody(name)
								.build()
				).name("Router");

//        DataStream<RoutableMessage> namesIngress2 =
//                names.map(name ->
//                        RoutableMessageBuilder.builder()
//                                .withTargetAddress(GREET2, name)
//                                .withMessageBody(name)
//                                .build()
//                ).name("Router2");

		StatefulFunctionEgressStreams egresses =
				StatefulFunctionDataStreamBuilder.builder("example")
						.withDataStreamAsIngress(namesIngress)
//                        .withDataStreamAsIngress(namesIngress2)
						.withFunctionProvider(GREET, unused -> new GreetFunction())
                        .withFunctionProvider(GREET2, unused -> new GreetFunction2())
                        .withRequestReplyRemoteFunction(
								// this function will use the synchronous HTTP transport
								StatefulFunctionBuilder.requestReplyFunctionBuilder(
												REMOTE_GREET, URI.create("http://localhost:5000"))
										.withMaxRequestDuration(Duration.ofSeconds(15))
										.withMaxNumBatchRequests(500))
//						.withRequestReplyRemoteFunction(
//								// this function will use the asynchronous HTTP transport
//								StatefulFunctionBuilder.asyncRequestReplyFunctionBuilder(
//												REMOTE_GREET_ASYNC, URI.create("http://localhost:5000/statefun"))
//										.withMaxRequestDuration(Duration.ofSeconds(15))
//										.withMaxNumBatchRequests(500))
						.withEgressId(GREETINGS)
//                        .withEgressId(GREETINGS2)
						.withConfiguration(statefunConfig)
						.build(env);

        DataStream<String> greetingsEgress = egresses.getDataStreamForEgressId(GREETINGS);

//        DataStream<String> greetingsEgress2 = egresses.getDataStreamForEgressId(GREETINGS2);

		greetingsEgress.print();
//        greetingsEgress2.print();


		// Execute program, beginning computation.
		env.execute("Cross Cluster Stream");
	}
}
