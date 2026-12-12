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

/// Creates and retains one object per key on the main actor.
///
/// Use a factory that creates a fresh bucket for each key. Resetting that
/// bucket preserves its identity and leaves other partitions untouched.
///
/// ```swift
/// let profiles = Partitioned { (id: Int) in
///     ValueBucket(Profile.self, remote: RemoteSource { try await api.profile(id) })
/// }
/// ```
@MainActor
public final class Partitioned<Key: Hashable, Value: AnyObject> {
    private let create: @MainActor (Key) -> Value
    private var values: [Key: Value] = [:]

    /// Creates an empty container.
    ///
    /// - Parameter create: Runs synchronously on first access to each key.
    ///   Avoid requesting the same key recursively inside the factory.
    public init(_ create: @escaping @MainActor (Key) -> Value) {
        self.create = create
    }

    /// Returns the same object for equal keys, including concurrent requests.
    public subscript(key: Key) -> Value {
        if let value = values[key] { return value }
        let value = create(key)
        values[key] = value
        return value
    }
}
