package net.dev4any1.qbench;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsAsyncClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishRequest.Builder;
import software.amazon.awssdk.services.sns.model.PublishResponse;
import software.amazon.awssdk.services.sns.model.SubscribeRequest;
import software.amazon.awssdk.services.sns.model.UnsubscribeRequest;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesRequest;

class AwsClients {

	final static Logger LOG = LoggerFactory.getLogger(AwsClients.class);

	static SnsAsyncClient snsClient(Region region, String profile) {
		return profile != null
				? SnsAsyncClient.builder().region(region)
						.credentialsProvider(ProfileCredentialsProvider.create(profile)).build()
				: SnsAsyncClient.builder().region(region).build();
	}

	static SqsAsyncClient sqsClient(Region region, String profile) {
		return profile != null
				? SqsAsyncClient.builder().region(region)
						.credentialsProvider(ProfileCredentialsProvider.create(profile)).build()
				: SqsAsyncClient.builder().region(region).build();
	}

	static class QueueManager {

		static CompletableFuture<SendMessageResponse> send(SqsAsyncClient sqsClient, String queueUrl, String message) {
			software.amazon.awssdk.services.sqs.model.SendMessageRequest.Builder builder = queueUrl.endsWith(".fifo")
					? adjustForFifoTopic(queueUrl, message, "exactly-same-group-id")
					: adjustForStandardTopic(queueUrl, message);
			return sqsClient.sendMessage(builder.build());
		}

		private static software.amazon.awssdk.services.sqs.model.SendMessageRequest.Builder adjustForFifoTopic(
				String queueUrl, String message, String fifoMmessageGroupId) {
			final String uuid = UUID.randomUUID().toString();
			return SendMessageRequest.builder().queueUrl(queueUrl).messageBody(message)
					.messageGroupId(fifoMmessageGroupId).messageDeduplicationId(uuid);
		}

		private static software.amazon.awssdk.services.sqs.model.SendMessageRequest.Builder adjustForStandardTopic(
				String queueUrl, String message) {
			return SendMessageRequest.builder().queueUrl(queueUrl).messageBody(message);

		}

		static CompletableFuture<List<Message>> receive(SqsAsyncClient sqsClient, String queueUrl, int maxBatch, int timeout,
				int visibilityTimeout) {
			ReceiveMessageRequest request = ReceiveMessageRequest.builder().queueUrl(queueUrl).maxNumberOfMessages(maxBatch)
					.waitTimeSeconds(timeout).visibilityTimeout(visibilityTimeout).build();
			return sqsClient.receiveMessage(request).thenApply(response -> {
				return getMessagesAndDelete(sqsClient, queueUrl, response);
			});
		}

		private static List<Message> getMessagesAndDelete(SqsAsyncClient sqsClient, String queueUrl,
				ReceiveMessageResponse response) {
			response.messages().parallelStream().forEach(m -> {
				delete(sqsClient, queueUrl, m.receiptHandle()).whenComplete((resp, err) -> {
					LOG.debug("deleted messageId: " + m.messageId() + " by requestId: "
							+ resp.responseMetadata().requestId());
				});
			});
			return response.messages();
		}

		private static CompletableFuture<DeleteMessageResponse> delete(SqsAsyncClient sqsClient, String queueUrl,
				String receiptHandle) {
			DeleteMessageRequest request = DeleteMessageRequest.builder().queueUrl(queueUrl)
					.receiptHandle(receiptHandle).build();
			return sqsClient.deleteMessage(request);
		}
	}

	static class NotificationPublisher {

		static CompletableFuture<PublishResponse> publish(SnsAsyncClient sns, String topicArn, String subject,
				String message, String fifoGroupId) {
			Builder builder = topicArn.endsWith(".fifo") ? adjustForFifoTopic(topicArn, subject, message, fifoGroupId)
					: adjustForStandardTopic(topicArn, subject, message);
			return sns.publish(builder.build());
		}

		private static Builder adjustForFifoTopic(String topicArn, String subject, String message,
				String fifoMessageGroupId) {
			final String uuid = UUID.randomUUID().toString();
			return PublishRequest.builder().topicArn(topicArn).subject(subject).message(message)
					.messageGroupId(fifoMessageGroupId).messageDeduplicationId(uuid);
		}

		private static Builder adjustForStandardTopic(String topicArn, String subject, String message) {
			return PublishRequest.builder().topicArn(topicArn).subject(subject).message(message);
		}

		static class DeliverySetup {

			static CompletableFuture<String> connectQueueToTopic(SnsAsyncClient sns, SqsAsyncClient sqs, String topicArn,
					String queueUrl) {
				return sqs.getQueueAttributes(GetQueueAttributesRequest.builder().queueUrl(queueUrl)
						.attributeNames(QueueAttributeName.QUEUE_ARN).build()).thenCompose(attrResp -> {
							String queueArn = attrResp.attributes().get(QueueAttributeName.QUEUE_ARN);
							return sqs
									.setQueueAttributes(SetQueueAttributesRequest.builder().queueUrl(queueUrl)
											.attributes(getQueueAttributeMap(getPolicy(queueArn, topicArn))).build())
									.thenCompose(setAttrResp -> sns
											.subscribe(SubscribeRequest.builder().topicArn(topicArn).protocol("sqs")
													.endpoint(queueArn).build())
											.thenApply(subResp -> subResp.subscriptionArn()));
						});
			}

			// to remove policy setQueueAttributes of POLICY to an empty string.
			static CompletableFuture<Void> disconnectQueueFromTopic(SnsAsyncClient sns, SqsAsyncClient sqs,
					String subscribtionArn, String queueUrl) {
				return sqs.getQueueAttributes(GetQueueAttributesRequest.builder().queueUrl(queueUrl)
						.attributeNames(QueueAttributeName.QUEUE_ARN).build()).thenCompose(attrResp -> {
							return sqs
									.setQueueAttributes(SetQueueAttributesRequest.builder().queueUrl(queueUrl)
											.attributes(getQueueAttributeMap("")).build())
									.thenCompose(setAttrResp -> sns
											.unsubscribe(
													UnsubscribeRequest.builder().subscriptionArn(subscribtionArn).build())
											.thenApply(unSubResp -> null));
						});
			}

			private static String getPolicy(String queueArn, String topicArn) {

				return String.format(
						"{" + "  \"Version\":\"2012-10-17\"," + "  \"Statement\":[{" + "    \"Effect\":\"Allow\","
								+ "    \"Principal\":\"*\"," + "    \"Action\":\"sqs:SendMessage\","
								+ "    \"Resource\":\"%s\","
								+ "    \"Condition\":{\"ArnEquals\":{\"aws:SourceArn\":\"%s\"}}" + "  }]" + "}",
						queueArn, topicArn);
			}

			private static Map<QueueAttributeName, String> getQueueAttributeMap(String policy) {
				Map<QueueAttributeName, String> attrMap = new HashMap<>();
				attrMap.put(QueueAttributeName.POLICY, policy);
				return attrMap;
			}

		}

	}
}