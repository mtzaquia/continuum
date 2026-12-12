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

/// Owns a single value, including an optional or an array treated as a whole.
///
/// ```swift
/// let nickname = ValueBucket(String?.self)
/// let profile = ValueBucket(remote: RemoteSource { try await client.profile() })
/// ```
@MainActor
public final class ValueBucket<Value: Sendable, Operation: Sendable, Remote: RemoteSourceKind>:
    _CoreBucket<Value, Operation, Remote>
{
    /// The current value, including an available optional payload.
    public var value: Availability<Value> { availability }

    /// Creates a single-value bucket backed by local data.
    ///
    /// The optional name labels errors and diagnostics.
    public convenience init(
        _ type: Value.Type = Value.self,
        name: String? = nil,
        local: LocalSource<Value> = .inMemory()
    ) where Remote == RemoteKind.None, Operation == MutationAction<Value> {
        self.init(type, name: name, local: local, mutate: .direct)
    }

    /// Creates the bucket with a typed mutation handler.
    public init(
        _ type: Value.Type = Value.self,
        name: String? = nil,
        local: LocalSource<Value> = .inMemory(),
        mutate: Mutate<Operation, Value>
    ) where Remote == RemoteKind.None {
        super.init(
            editing: { $0 }, storing: { $0 }, normalize: { $0 }, count: { _ in 1 },
            name: name, local: local, remote: nil, mutate: mutate, staleAfter: nil
        )
    }

    /// Creates a single-value bucket with a remote source.
    ///
    /// Set `staleAfter` to a nonnegative duration for automatic validation.
    /// The optional name labels errors and diagnostics.
    public convenience init(
        _ type: Value.Type = Value.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<Value> = .inMemory(),
        remote: RemoteSource<Value, Remote>
    ) where Remote: RemoteLoadingKind, Operation == MutationAction<Value> {
        self.init(type, name: name, staleAfter: staleAfter, local: local, remote: remote, mutate: .direct)
    }

    /// Creates the bucket with a typed mutation handler.
    public init(
        _ type: Value.Type = Value.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<Value> = .inMemory(),
        remote: RemoteSource<Value, Remote>,
        mutate: Mutate<Operation, Value>
    ) where Remote: RemoteLoadingKind {
        super.init(
            editing: { $0 }, storing: { $0 }, normalize: { $0 }, count: { _ in 1 },
            name: name, local: local, remote: remote.operation, mutate: mutate, staleAfter: staleAfter
        )
    }
}

/// A value bucket that accepts mutation closures directly.
public typealias DirectValueBucket<Value: Sendable, Remote: RemoteSourceKind> =
    ValueBucket<Value, MutationAction<Value>, Remote>
