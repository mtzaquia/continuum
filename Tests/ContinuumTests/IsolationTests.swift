import Continuum
import Testing

@Suite("Isolation")
nonisolated struct IsolationTests {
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
