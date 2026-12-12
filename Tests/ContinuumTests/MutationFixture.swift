@testable import Continuum
import Testing

extension ValueBucket where Operation == MutationAction<Value> {
    func put(_ value: Value) async throws {
        try #require(isLoaded)
        try await mutate { try await $0.update { _ in .available(value) } }
    }

    func delete() async throws {
        try await mutate { try await $0.update { _ in .unavailable } }
    }
}

extension IndexedBucket where Operation == MutationAction<IdentifiedArray<ID, Item>> {
    func put(_ value: Item) async throws {
        try #require(isLoaded)
        try await mutate { mutation in
            try await mutation.update { items in
                var items = items
                items.updateOrAppend(value)
                return .available(items)
            }
        }
    }

    func delete(_ input: ID) async throws {
        try await mutate { mutation in
            try await mutation.update { items in
                var items = items
                items.remove(id: input)
                return .available(items)
            }
        }
    }
}
