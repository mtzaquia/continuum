import Continuum
import Testing

@Suite("Isolation")
nonisolated struct IsolationTests {
    @Test("Value and source APIs remain usable away from the main actor")
    func nonisolatedValues() async {
        let source = LocalSource<Int>.inMemory(initialValue: .available(42))
        let (state, pagination) = await MainActor.run {
            let bucket = ValueBucket(
                Int.self,
                remote: RemoteSource(pagination: .replacing) {
                    Page(value: 1, next: 2)
                } page: { cursor in
                    Page(value: cursor, next: nil, previous: 1)
                }
            )
            return (bucket.state, bucket.pagination)
        }

        #expect([source].count == 1)
        #expect(state.isLoading == false)
        #expect(state.isLoaded == false)
        #expect(!pagination.isLoadingNextPage)
        #expect(!pagination.isLoadingPreviousPage)
        #expect(pagination.hasNextPage == false)
        #expect(pagination.hasPreviousPage == false)
    }
}
