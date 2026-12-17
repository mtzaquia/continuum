import Foundation
import Testing
@testable import Continuum

@Suite("Diagnostics", .serialized)
struct DiagnosticsTests {
    private struct SensitiveError: LocalizedError {
        let secret: String

        var errorDescription: String? {
            "The private value was \(secret)"
        }
    }

    private let identity = BucketLogIdentity(
        namespace: "posts",
        instanceID: "FACE1234-0000-0000-0000-000000000000"
    )

    @Test("Every event has a deliberate minimum level")
    func eventLevels() {
        let error = SensitiveError(secret: "never-log-me")
        let normalEvents: [ContinuumLogEvent] = [
            .loadRequested(identity, policy: .automatic, established: false),
            .loadReturnedMemory(identity, count: 2, freshness: .unlimited),
            .loadRequiresValidation(identity, freshness: .unvalidated(staleAfter: .seconds(10))),
            .loadJoined(identity, activeOperationID: "AAAA1111"),
            .localSourceHit(identity, count: 2),
            .cachedSnapshotPublished(identity, count: 2),
            .loadCompleted(
                identity,
                origin: "remote",
                count: 2,
                hasNextPage: true
            ),
            .operationSuperseded(
                identity,
                operation: "load",
                replacement: "remote-load",
                replacementOperationID: "BBBB2222"
            ),
            .operationCancelled(identity, operation: "load"),
            .operationFailed(identity, operation: "load", error: error),
            .mutationRequested(identity, kind: .mutate, queued: false),
            .mutationCompleted(
                identity,
                kind: .mutate,
                count: 3,
                established: true
            ),
            .paginationRequested(identity),
            .paginationWaitingForLoad(
                identity,
                activeOperationID: "AAAA1111"
            ),
            .paginationJoined(
                identity,
                activeOperationID: "BBBB2222"
            ),
            .paginationExhausted(identity, count: 3),
            .paginationCompleted(
                identity,
                count: 4,
                hasNextPage: false
            ),
            .invalidationReceived(identity),
            .localReadSkipped(identity),
            .localUnavailable(identity),
            .markedStale(identity),
            .compositionRequested("A", .automatic),
            .compositionFinished("A", cancelled: false, available: true, errors: 1),
            .transformFailed("A", error),
            .lookupFinished("A", error: error),
            .invalidationStreamFailed(identity, error: error),
        ]
        let traceEvents: [ContinuumLogEvent] = [
            .bucketConfigured(
                identity,
                customStorage: true,
                hasRemote: true,
                paginated: true,
                invalidates: true,
                staleAfter: nil
            ),
            .localSourceStarted(identity),
            .localSourceMissed(identity),
            .remoteSourceStarted(identity),
            .remoteMutationStarted(identity, kind: .mutate),
            .compositionEvaluated("A", available: true, errors: 0),
            .lookupStarted("A", retry: true),
            .lookupFinished("A", error: nil),
            .mutationStep(identity, .skippedEntry),
            .persistenceStarted(identity, .replace),
            .persistenceCompleted(identity, .replace),
        ]

        #expect(normalEvents.allSatisfy { $0.minimumLevel == .normal })
        #expect(traceEvents.allSatisfy { $0.minimumLevel == .trace })
    }

    @Test("Log levels include only their intended events")
    func levelInclusion() {
        #expect(Continuum.DebugLogLevel.off.includes(.normal) == false)
        #expect(Continuum.DebugLogLevel.off.includes(.trace) == false)
        #expect(Continuum.DebugLogLevel.normal.includes(.normal))
        #expect(Continuum.DebugLogLevel.normal.includes(.trace) == false)
        #expect(Continuum.DebugLogLevel.trace.includes(.normal))
        #expect(Continuum.DebugLogLevel.trace.includes(.trace))
    }

    @Test("Disabled events are not constructed")
    func lazyEvents() {
        Continuum.debug = .off
        defer { Continuum.debug = .off }
        var constructions = 0

        continuumDebug(traceEvent(constructions: &constructions))
        #expect(constructions == 0)
    }

    @Test("Load messages are deterministic and escaped")
    func loadRendering() {
        let identity = BucketLogIdentity(
            namespace: "posts\n\"private\"\\archive",
            instanceID: "face1234-more"
        )
        let event = ContinuumLogEvent.loadRequested(
            identity,
            policy: .remote,
            established: true
        )

        #expect(
            event.renderedMessage(operationID: "12ab34cd-more")
                == """
                [load][12AB34CD] ⇢ requested \
                bucket="posts\\n\\\"private\\\"\\\\archive" \
                instance=FACE1234 \
                policy=remote established=true
                """
        )
    }

    @Test("Bucket setup logs the configured freshness interval")
    func freshnessConfigurationRendering() {
        let event = ContinuumLogEvent.bucketConfigured(
            identity,
            customStorage: false,
            hasRemote: true,
            paginated: false,
            invalidates: false,
            staleAfter: .milliseconds(1250)
        )

        #expect(
            event.renderedMessage(operationID: nil)
                == """
                [lifecycle] • configured bucket="posts" instance=FACE1234 \
                local=memory remote=true paginated=false invalidation=false stale-after=1.25s
                """
        )
    }

    @Test("Cached load decisions report freshness, age, and interval")
    func freshnessDecisionRendering() {
        let memory = "[load][12AB34CD] ✓ returned established memory bucket=\"posts\" instance=FACE1234 count=2"
        let validation = "[load][12AB34CD] ↻ requires remote validation bucket=\"posts\" instance=FACE1234"

        #expect(
            ContinuumLogEvent.loadReturnedMemory(identity, count: 2, freshness: .unlimited)
                .renderedMessage(operationID: "12AB34CD") == "\(memory) freshness=unlimited"
        )
        #expect(
            ContinuumLogEvent.loadReturnedMemory(identity, count: 2, freshness: .validated(age: .seconds(9), staleAfter: .seconds(10)))
                .renderedMessage(operationID: "12AB34CD") == "\(memory) freshness=fresh age=9.0s stale-after=10.0s"
        )
        #expect(
            ContinuumLogEvent.loadRequiresValidation(identity, freshness: .explicitlyStale)
                .renderedMessage(operationID: "12AB34CD") == "\(validation) freshness=stale reason=explicit"
        )
        #expect(
            ContinuumLogEvent.loadRequiresValidation(identity, freshness: .unvalidated(staleAfter: .seconds(10)))
                .renderedMessage(operationID: "12AB34CD") == "\(validation) freshness=unvalidated stale-after=10.0s"
        )
        #expect(
            ContinuumLogEvent.loadRequiresValidation(identity, freshness: .validated(age: .seconds(10), staleAfter: .seconds(10)))
                .renderedMessage(operationID: "12AB34CD") == "\(validation) freshness=stale age=10.0s stale-after=10.0s"
        )
    }

    @Test("Outcome messages contain state but never payloads")
    func outcomeRendering() {
        let event = ContinuumLogEvent.mutationCompleted(
            identity,
            kind: .mutate,
            count: 42,
            established: true
        )

        #expect(
            event.renderedMessage(operationID: "ABCDEF12")
                == """
                [mutation][ABCDEF12] ✓ completed mutate \
                bucket="posts" instance=FACE1234 \
                count=42 established=true
                """
        )
    }

    @Test("Failures render only the error type")
    func errorRedaction() {
        let event = ContinuumLogEvent.operationFailed(
            identity,
            operation: "load",
            error: SensitiveError(secret: "never-log-me")
        )
        let rendered = event.renderedMessage(operationID: "BADF00D0")

        #expect(
            rendered
                == """
                [operation][BADF00D0] ✗ load failed \
                bucket="posts" instance=FACE1234 \
                error=SensitiveError
                """
        )
        #expect(rendered.contains("never-log-me") == false)
        #expect(rendered.contains("private value") == false)
    }

    @Test("Always-on persistence errors omit bucket names and private descriptions")
    func persistenceErrors() {
        let privateBucket = BucketLogIdentity(namespace: "private-account", instanceID: "face1234-more")
        let failure = SensitiveError(secret: "never-log-me")
        ContinuumLogContext.withOperationID("abcd1234-rest") {
            let confirmation = PersistenceFailure.confirmation.message(privateBucket, error: failure)
            let rollback = PersistenceFailure.rollback.message(privateBucket, error: failure)
            #if DEBUG
            #expect(confirmation == "[persistence][ABCD1234] ✗ persist-confirmation failed instance=FACE1234 error=SensitiveError")
            #expect(rollback == "[persistence][ABCD1234] ✗ rollback failed instance=FACE1234 error=SensitiveError")
            #else
            #expect(confirmation == "[persistence] ✗ persist-confirmation failed error=SensitiveError")
            #expect(rollback == "[persistence] ✗ rollback failed error=SensitiveError")
            #endif
        }
    }

    @Test("A stored mutation has a safe name and computed key paths fall back")
    func mutationNames() {
        struct Edits: MutationSet {
            typealias Snapshot = Int
            let rename: Mutation<String, Void>
            var computed: Mutation<String, Void> { rename }
        }
        let kind = BucketMutationKind.binding(\Edits.rename)
        #if DEBUG
        #expect(kind == .named("rename"))
        #else
        #expect(kind == .mutate)
        #endif
        #expect(BucketMutationKind.binding(\Edits.computed) == .mutate)
        let event = ContinuumLogEvent.mutationRequested(identity, kind: .named("rename"), queued: true)
        #expect(event.renderedMessage(operationID: "ABCD1234") ==
            #"[mutation][ABCD1234] ⇢ requested rename bucket="posts" instance=FACE1234 queued=true"#)
    }

    @Test("Derived failures correlate with the load without revealing related IDs or errors")
    func derivedFailures() {
        let failure = SensitiveError(secret: "never-log-me")
        let lookup = ContinuumLogEvent.lookupFinished("abc12345-rest", error: failure)
        let transform = ContinuumLogEvent.transformFailed("face1234-rest", failure)
        let cancelled = ContinuumLogEvent.lookupFinished("abc12345-rest", error: CancellationError())
        #expect(lookup.renderedMessage(operationID: "AABBCCDD") ==
            "[relationship][AABBCCDD] ✗ lookup failed lookup=ABC12345 error=SensitiveError")
        #expect(transform.renderedMessage(operationID: "AABBCCDD") ==
            "[composition][AABBCCDD] ✗ transform failed instance=FACE1234 error=SensitiveError")
        #expect(cancelled.marker == "•")
    }

    @Test("Snapshot counts distinguish array entries from a single value")
    func arrayCounts() {
        #expect(snapshotCount([Int]()) == 0)
        #expect(snapshotCount([1, 2, 2]) == 3)
        #expect(snapshotCount("one value") == 1)
    }

    @Test("Operation identifiers follow the build configuration")
    func operationIdentifiers() async {
        #expect(ContinuumLogContext.operationID == nil)

        let first = await ContinuumLogContext.withOperation {
            let outer = ContinuumLogContext.operationID
            let inherited = await ContinuumLogContext.withOperation {
                await Task.yield()
                return ContinuumLogContext.operationID
            }
            let nested = await ContinuumLogContext.withOperationID("INNER-ID") {
                await Task.yield()
                return ContinuumLogContext.operationID
            }
            let restored = ContinuumLogContext.operationID
            return (outer, inherited, nested, restored)
        }
        let second = await ContinuumLogContext.withOperation {
            await Task.yield()
            return ContinuumLogContext.operationID
        }

        #if DEBUG
        #expect(first.0 != nil)
        #expect(first.0 == first.1)
        #expect(first.2 == "INNER-ID")
        #expect(first.0 == first.3)
        #expect(first.0 != second)
        #else
        #expect(first.0 == nil)
        #expect(first.1 == nil)
        #expect(first.2 == nil)
        #expect(first.3 == nil)
        #expect(second == nil)
        #endif
        #expect(ContinuumLogContext.operationID == nil)
    }

    @Test("The process-wide level supports concurrent access")
    func concurrentConfiguration() async {
        Continuum.debug = .off
        defer { Continuum.debug = .off }

        let levels = await withTaskGroup(
            of: Continuum.DebugLogLevel.self,
            returning: [Continuum.DebugLogLevel].self
        ) { group in
            for index in 0..<200 {
                group.addTask {
                    Continuum.debug = index.isMultiple(of: 2)
                        ? .normal
                        : .trace
                    return Continuum.debug
                }
            }

            var values: [Continuum.DebugLogLevel] = []
            for await value in group {
                values.append(value)
            }
            return values
        }

        #expect(levels.count == 200)
        #expect(levels.allSatisfy { $0 == .normal || $0 == .trace })
    }

    private func traceEvent(
        constructions: inout Int
    ) -> ContinuumLogEvent {
        constructions += 1
        return .remoteSourceStarted(identity)
    }
}
