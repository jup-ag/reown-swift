import WalletConnectUtils
import Foundation
import Combine
import JSONRPC
import XCTest
@testable import WalletConnectRelay

final class RelayClientTests: XCTestCase {

    var sut: RelayClient!
    var dispatcher: DispatcherMock!
    var publishers = Set<AnyCancellable>()
    var subscriptionsTracker: SubscriptionsTrackerMock!

    override func setUp() {
        dispatcher = DispatcherMock()
        let logger = ConsoleLogger()
        let clientIdStorage = ClientIdStorageMock()
        let rpcHistory = RPCHistoryFactory.createForRelay(keyValueStorage: RuntimeKeyValueStorage())
        subscriptionsTracker = SubscriptionsTrackerMock()
        sut = RelayClient(dispatcher: dispatcher, logger: logger, rpcHistory: rpcHistory, clientIdStorage: clientIdStorage, subscriptionsTracker: subscriptionsTracker)
    }

    override func tearDown() {
        Thread.sleep(forTimeInterval: 0.2)
        sut = nil
        dispatcher = nil
        super.tearDown()
    }

    func testNotifyOnSubscriptionRequest() {
        let expectation = expectation(description: "Relay must notify listener on a Subscription request")
        let topic = "0987"
        let message = "qwerty"
        let subscriptionId = "sub-id"
        let subscription = Subscription(id: subscriptionId, topic: topic, message: message, attestation: nil)
        let request = subscription.asRPCRequest()

        sut.messagePublisher.sink { (subscriptionTopic, subscriptionMessage, _, _) in
            XCTAssertEqual(subscriptionMessage, message)
            XCTAssertEqual(subscriptionTopic, topic)
            expectation.fulfill()
        }.store(in: &publishers)

        dispatcher.onMessage?(try! request.asJSONEncodedString())
        waitForExpectations(timeout: 0.001, handler: nil)
    }

    func testSubscribeRequest() async {
        try? await sut.subscribe(topic: "")
        let request = dispatcher.getLastRequestSent()
        XCTAssertNotNil(request)
    }

    func testUnsubscribeRequest() {
        let topic = String.randomTopic()
        subscriptionsTracker.setSubscription(for: topic, id: "")
        sut.unsubscribe(topic: topic) { error in
            XCTAssertNil(error)
        }
        let request = dispatcher.getLastRequestSent()
        XCTAssertNotNil(request)
    }

    func testSubscriptionRequestDeliveredOnce() {
        let expectation = expectation(description: "Duplicate Subscription requests must notify only the first time")
        let request = Subscription.init(id: "sub_id", topic: "topic", message: "message").asRPCRequest()
        
        sut.messagePublisher.sink { (_, _, _, _) in
            expectation.fulfill()
        }.store(in: &publishers)

        dispatcher.onMessage?(try! request.asJSONEncodedString())
        dispatcher.onMessage?(try! request.asJSONEncodedString())
        waitForExpectations(timeout: 0.1, handler: nil)
    }

    func testSendOnSubscribe() async {
        try? await sut.subscribe(topic: "")
        XCTAssertTrue(dispatcher.sent)
    }

    func testSendOnUnsubscribe() {
        let topic = "123"
        subscriptionsTracker.setSubscription(for: topic, id: "")
        sut.unsubscribe(topic: topic) {_ in }
        XCTAssertTrue(dispatcher.sent)
    }

    /// The relay can acknowledge a publish before `protectedSend` returns: `DispatcherMock` acknowledges
    /// inside the send. An acknowledgement nobody listens for yet is dropped, and the publish then throws
    /// `requestTimeout` once the 60 s are up, although the relay took the message.
    func testAPublishTheRelayAcknowledgesBeforeItsSendReturnsSucceeds() async {
        do {
            try await sut.publish(topic: "topic", payload: "answer", tag: 1109, prompt: false, ttl: 300)
        } catch {
            XCTFail("the relay acknowledged the publish, but it threw \(error)")
        }
        XCTAssertTrue(dispatcher.sent)
    }

    /// The usual order: the relay acknowledges once the send has returned.
    func testAPublishTheRelayAcknowledgesAfterItsSendReturnsSucceeds() async throws {
        dispatcher.acknowledgesInSend = false
        var sentMessages: AsyncStream<String>.Continuation?
        let sent = AsyncStream<String> { sentMessages = $0 }
        dispatcher.onSend = { sentMessages?.yield($0) }

        let publishing = Task { try await self.sut.publish(topic: "topic", payload: "answer", tag: 1109, prompt: false, ttl: 300) }
        var messages = sent.makeAsyncIterator()
        let next = await messages.next()
        let message = try XCTUnwrap(next)
        let request = try JSONDecoder().decode(RPCRequest.self, from: Data(message.utf8))
        dispatcher.onMessage?(try RPCResponse(matchingRequest: request, result: AnyCodable(true)).asJSONEncodedString())

        do {
            try await publishing.value
        } catch {
            XCTFail("the relay acknowledged the publish, but it threw \(error)")
        }
    }

    /// The relay can answer a subscribe before `protectedSend` returns. An answer nobody listens for
    /// yet is dropped, so the topic was never tracked: it was not resubscribed after a reconnect and
    /// could not be unsubscribed. Based on upstream fe83ffc7.
    func testASubscribeTheRelayAnswersBeforeItsSendReturnsIsTracked() async throws {
        dispatcher.acknowledgesInSend = false
        dispatcher.onSend = { [unowned self] message in
            guard let request = try? JSONDecoder().decode(RPCRequest.self, from: Data(message.utf8)) else { return }
            let ids = (try? request.params?.get(BatchSubscribe.Params.self))?.topics.map { "sub-\($0)" }
            let result = ids.map { AnyCodable($0) } ?? AnyCodable("sub-single")
            self.dispatcher.onMessage?(try! RPCResponse(matchingRequest: request, result: result).asJSONEncodedString())
        }

        try await sut.subscribe(topic: "single")
        try await sut.batchSubscribe(topics: ["a", "b"])

        XCTAssertEqual(subscriptionsTracker.getSubscription(for: "single"), "sub-single")
        XCTAssertEqual(subscriptionsTracker.getSubscription(for: "a"), "sub-a")
        XCTAssertEqual(subscriptionsTracker.getSubscription(for: "b"), "sub-b")
    }

    /// The usual order: the relay answers once the send has returned.
    func testASubscribeTheRelayAnswersAfterItsSendReturnsIsTracked() async throws {
        dispatcher.acknowledgesInSend = false

        try await sut.subscribe(topic: "single")
        let request = dispatcher.getLastRequestSent()
        dispatcher.onMessage?(try RPCResponse(matchingRequest: request, result: AnyCodable("sub-single")).asJSONEncodedString())

        XCTAssertEqual(subscriptionsTracker.getSubscription(for: "single"), "sub-single")
    }
}
