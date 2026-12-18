import Continuum
import Testing

@Suite("Isolation")
nonisolated struct IsolationTests {
    @MainActor
    @Test("Detached callers bind mutations synchronously and execute edits on the main actor")
    func detachedMutationLookup() async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(0)),
            mutations: TestEdits<Int, Int>(edit: .update { value, delta in
                MainActor.preconditionIsolated()
                return .available(value + delta)
            })
        )
        let mapped = Mapped(bucket) { String($0) }
        let editor: any Mutating<TestEdits<Int, Int>> = mapped

        try await Task.detached {
            let direct = bucket.edit
            let throughMapping = mapped.edit
            let throughProtocol = editor.edit
            try await direct(1)
            try await throughMapping(2)
            try await throughProtocol(4)
        }.value

        #expect(bucket.value == .available(7))
        #expect(mapped.value == .available("7"))
    }

    @Test("Value and source APIs remain usable away from the main actor", arguments: BucketForm.allCases)
    func nonisolatedValues(form: BucketForm) async {
        let source = LocalSource<Int>.inMemory(initialValue: .available(42))
        let (isLoading, isLoaded, pagination) = await MainActor.run {
            let bucket = Bucket(
                [Int].self,
                remote: .initial {
                    Page(value: [1], next: 2)
                } next: { cursor in
                    Page(value: [cursor], next: nil)
                }
            ).tested(as: form)
            return (bucket.isLoading, bucket.isLoaded, bucket.pagination)
        }

        #expect([source].count == 1)
        #expect(isLoading == false)
        #expect(isLoaded == false)
        #expect(!pagination.isLoadingNextPage)
        #expect(pagination.hasNextPage == false)
    }
}
