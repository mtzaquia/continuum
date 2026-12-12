//
//  Copyright (c) 2026 @mtzaquia
//
//  Permission is hereby granted, free of charge, to any person obtaining a copy
//  of this software and associated documentation files (the "Software"), to deal
//  in the Software without restriction, including without limitation the rights
//  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//  copies of the Software, and to permit persons to whom the Software is
//  furnished to do so, subject to the following conditions:
//
//  The above copyright notice and this permission notice shall be included in all
//  copies or substantial portions of the Software.
//
//  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//  SOFTWARE.
//

@_exported import struct IdentifiedCollections.IdentifiedArray
@_exported import typealias IdentifiedCollections.IdentifiedArrayOf

/// A bucket holding any sendable snapshot.
public typealias ValueBucket<Value: Sendable, Operation: Sendable, Remote: RemoteSourceKind> =
    Bucket<Value, Operation, Remote>

/// A bucket whose snapshot is an ordered collection of uniquely identified items.
///
/// Use the same ID property in every source and edit. Each replacement snapshot
/// supplies its own index, which determines how the bucket looks up an ID.
public typealias IndexedBucket<
    ID: Hashable & Sendable,
    Item: Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = Bucket<IdentifiedArray<ID, Item>, Operation, Remote>

public extension Bucket {
    /// Returns the published item for an ID, or `.unavailable` without starting a load.
    subscript<ID, Item>(id: ID) -> Availability<Item> where Snapshot == IdentifiedArray<ID, Item> {
        guard case .available(let items) = value, let item = items[id: id] else { return .unavailable }
        return .available(item)
    }
}

/// A collection bucket whose index type is `Value.ID`.
public typealias IdentifiedBucket<Value: Identifiable & Sendable, Remote: RemoteSourceKind> =
    IndexedBucket<Value.ID, Value, Never, Remote> where Value.ID: Hashable & Sendable

/// A collection bucket with a typed mutation operation and `Value.ID` as its index.
public typealias MutableIdentifiedBucket<
    Value: Identifiable & Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = IndexedBucket<Value.ID, Value, Operation, Remote> where Value.ID: Hashable & Sendable
