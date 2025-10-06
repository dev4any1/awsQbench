package net.dev4any1.qbench;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.MissingResourceException;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import net.dev4any1.qbench.AwsClients.NotificationPublisher;
import net.dev4any1.qbench.AwsClients.QueueManager;
import net.dev4any1.qbench.AwsClients.NotificationPublisher.DeliverySetup;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsAsyncClient;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.Message;

interface AWSTest {

	static final Logger LOG = ResourceLoader.buildLogger();
	static final Properties PROPS = ResourceLoader.loadProperties();
	static final String TEST_MESSAGE = ResourceLoader.parseTestMessage();

	static final int TIMEOUT_SEC = Integer.valueOf(PROPS.getProperty("AWS_LONG_POLLING_TIMEOUT_SECONDS"));
	static final int VISIBILITY_TIMEOUT_SEC = Integer.valueOf(PROPS.getProperty("AWS_VISIBILITY_TIMEOUT_SECONDS"));
	static final int MAX_BATCH = Integer.valueOf(PROPS.getProperty("AWS_MAXBATCH"));
	// Set the profile for local run. Omit it for run inside AWS, e.g. on EC2
	static final String AWS_LOCAL_PROFILE = PROPS.getProperty("AWS_LOCAL_PROFILE");
	static final Region AWS_REGION = Region.of(PROPS.getProperty("AWS_REGION"));
	static final String SQS_ENDPOINT = "https://sqs." + AWS_REGION.toString().toLowerCase().replace("_", "-") + "."
			+ PROPS.getProperty("AWS_DOMAIN");
	static final String SNS_ENDPOINT = "https://sns." + AWS_REGION.toString().toLowerCase().replace("_", "-") + "."
			+ PROPS.getProperty("AWS_DOMAIN");
	static final int N_MSGS = Integer.valueOf(PROPS.getProperty("LOADTEST_MESSAGES_COUNT"));

	/**
	 * Sequentially executes a range of test cases, awaiting on each to complete
	 * 
	 * @param first - starting test case position
	 * @param last  - very past test case position
	 */

	static void run(int first, int last) {

		// Build expensive resources. "We recommend sharing a single instance of the
		// client to avoid the overhead of having too many connection pools that aren't
		// used effectively. All service clients are thread safe" (c) AWS team
		final SnsAsyncClient sns = AwsClients.snsClient(AWS_REGION, AWS_LOCAL_PROFILE);
		final SqsAsyncClient sqs = AwsClients.sqsClient(AWS_REGION, AWS_LOCAL_PROFILE);

		LOG.info("Executing tests: " + first + " - " + last + " with " + N_MSGS + " msgs each");
		for (int i = first; i <= last; i++) {
			LOG.info("Running [" + i + "] " + PROPS.getProperty("TEST_NAME_" + i));
			final String queueUrl = PROPS.getProperty("SQS_QUEUE_URL_" + i);
			final String topicArn = PROPS.getProperty("SNS_TOPIC_ARN_" + i);
			// SNS tests
			String subsctibtionArn = DeliverySetup.connectQueueToTopic(sns, sqs, topicArn, queueUrl).join();
			SNSTest.doPublishTest(sns, topicArn, new AtomicInteger(), System.nanoTime()).join();
			SNSTest.doReceiveTest(sqs, queueUrl, new AtomicInteger(), System.nanoTime()).join();
			DeliverySetup.disconnectQueueFromTopic(sns, sqs, subsctibtionArn, queueUrl).join();
			// SQS Tests on same Q
			SQSTest.doSendTest(sqs, queueUrl, new AtomicInteger(), System.nanoTime()).join();
			SQSTest.doReceiveTest(sqs, queueUrl, new AtomicInteger(), System.nanoTime()).join();
		}

		LOG.info("Done.");

	}

	static class SNSTest implements AWSTest {

		static CompletableFuture<Void> doPublishTest(SnsAsyncClient sns, String topicArn, AtomicInteger counter,
				long startNanos) {
			return NotificationPublisher
					.publish(sns, topicArn, "Test Subject", TEST_MESSAGE, "exactly-same-fifo-group-id")
					.thenCompose(publishResponce -> {
						LOG.debug("SNS published a message N " + counter.get() + " messageId: "
								+ publishResponce.messageId() + " status: "
								+ publishResponce.sdkHttpResponse().statusCode());
						if (counter.incrementAndGet() < N_MSGS) {
							return doPublishTest(sns, topicArn, counter, startNanos);
						} else {
							return CompletableFuture.runAsync(() -> {
								final double totalSec = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
										/ 1000.0;
								LOG.info(String.format(
										"SNS publishing throughput: [%.3f] messages/second; sends %d messages in %.3f seconds",
										N_MSGS / totalSec, N_MSGS, totalSec));
							});
						}
					});
		}

		static CompletableFuture<Void> doReceiveTest(SqsAsyncClient sqs, String queueUrl, AtomicInteger counter,
				long startNanos) {
			return QueueManager.receive(sqs, queueUrl, MAX_BATCH, TIMEOUT_SEC, VISIBILITY_TIMEOUT_SEC)
					.thenCompose(messages -> {
						for (Message msg : messages) {
							LOG.debug("SNS received msg N" + counter.get() + " of " + messages.size() + " length: "
									+ msg.body().length() + " id: " + msg.messageId());
							counter.incrementAndGet();
						}
						if (counter.get() < N_MSGS) {
							return doReceiveTest(sqs, queueUrl, counter, startNanos);
						} else {
							return CompletableFuture.runAsync(() -> {
								final float totalSec = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
										/ 1000;
								LOG.info(String.format(
										"SNS receiving throughput: [%.3f] messages/second; receives %d messages in %.3f seconds",
										N_MSGS / totalSec, N_MSGS, totalSec));
							});
						}
					});
		}
	}

	static class SQSTest implements AWSTest {

		static CompletableFuture<Void> doSendTest(SqsAsyncClient sqs, String queueUrl, AtomicInteger counter,
				long startNanos) {
			return QueueManager.send(sqs, queueUrl, TEST_MESSAGE).thenCompose(sendResponce -> {
				LOG.debug("SNS sends a message N " + counter.get() + " messageId: " + sendResponce.messageId()
						+ " code: " + sendResponce.sdkHttpResponse().statusCode());
				if (counter.incrementAndGet() < N_MSGS) {
					return doSendTest(sqs, queueUrl, counter, startNanos);
				} else {
					return CompletableFuture.runAsync(() -> {
						final double totalSec = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos) / 1000.0;
						LOG.info(String.format(
								"SQS sending throughput: [%.3f] messages/second; sends %d messages in %.3f seconds",
								N_MSGS / totalSec, N_MSGS, totalSec));
					});
				}
			});
		}

		static CompletableFuture<Void> doReceiveTest(SqsAsyncClient sqs, String queueUrl, AtomicInteger counter,
				long startNanos) {
			return QueueManager.receive(sqs, queueUrl, MAX_BATCH, TIMEOUT_SEC, VISIBILITY_TIMEOUT_SEC)
					.thenCompose(messages -> {
						for (Message msg : messages) {
							LOG.debug("SQS received msg N" + counter.get() + " of " + messages.size() + " length: "
									+ msg.body().length() + " id: " + msg.messageId());
							counter.incrementAndGet();
						}
						if (counter.get() < N_MSGS) {
							return doReceiveTest(sqs, queueUrl, counter, startNanos);
						} else {
							return CompletableFuture.runAsync(() -> {
								final double totalSec = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
										/ 1000;
								LOG.info(String.format(
										"SQS receiving throughput: [%.3f] messages/second; receives %d messages in %.3f seconds",
										N_MSGS / totalSec, N_MSGS, totalSec));
							});
						}
					});
		}
	}

	static int getTestCount() {
		int count = 0;
		while (null != PROPS.getProperty("SQS_QUEUE_URL_" + count)) {
			count++;
		}
		if (--count == -1) {
			throw new MissingResourceException("bad test sequence, please see", AWSTest.class.getName(),
					"app.properties");
		}
		return count;
	}

	static class ResourceLoader {
		private static Properties loadProperties() {
			Properties props = new Properties();
			try (InputStream externalPropsIS = new FileInputStream("app.properties")) {
				props.load(externalPropsIS);
				LOG.debug("External props are loaded \n" + props.toString().replace(",", "\n"));
			} catch (IOException ioe) {
				try (InputStream defaultPropsIS = AWSTest.class.getClassLoader().getResource("app.properties")
						.openStream()) {
					props.load(defaultPropsIS);
					LOG.debug("Default props are loaded \n" + props.toString().replace(",", "\n"));
				} catch (IOException e) {
					throw new MissingResourceException("Unable to load properties", AWSTest.class.getName(),
							"app.properties");
				}
			}
			return props;
		};

		// if there is a logger configuration around - lets try it
		private static Logger buildLogger() {
			Path path = Paths.get("log4j2.xml");
			if (Files.exists(path)) {
				System.setProperty("log4j.configurationFile", path.toAbsolutePath().toString());
				System.out.println("External logger config is loaded " + path.toAbsolutePath().toString());
			}
			return LoggerFactory.getLogger(AWSTest.class);
		}

		static String parseTestMessage() {
			String result = null;
			try (InputStream externalMessageIS = new FileInputStream("template.xml");
					BufferedReader bufReader = new BufferedReader(
							new InputStreamReader(externalMessageIS, StandardCharsets.UTF_8))) {
				result = bufReader.lines().collect(Collectors.joining("\n"));
				LOG.debug("External message template is loaded");
			} catch (IOException e) {
				try (Reader reader = new InputStreamReader(
						AWSTest.class.getClassLoader().getResource("template.xml").openStream(),
						StandardCharsets.UTF_8); BufferedReader bufReader = new BufferedReader(reader)) {
					result = bufReader.lines().collect(Collectors.joining("\n"));
					LOG.debug("Default message template is loaded");
				} catch (IOException e1) {
					throw new MissingResourceException("unable to load message template", AWSTest.class.getName(),
							"resource.xml");
				}
			}
			return result;
		}
	}
}
