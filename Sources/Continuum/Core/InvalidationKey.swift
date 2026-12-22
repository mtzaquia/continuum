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

/// Tracks observable dependencies for proactive resets. Synchronous checks
/// sample the same key without replacing a pending willSet observation.
@MainActor
final class InvalidationKey {
    private let read: @MainActor @Sendable () -> any Equatable
    private let observation = ObservationSubscription()
    private var previous: (any Equatable)?
    private(set) var revision: UInt = 0

    init(_ read: @escaping @MainActor @Sendable () -> any Equatable) {
        self.read = read
    }

    func observe(onChange: @escaping @MainActor () -> Void) {
        let next = observation.track(read) { [weak self] in
            self?.observe(onChange: onChange)
        }
        if update(next) { onChange() }
    }

    func hasChanged() -> Bool {
        update(read())
    }

    private func update(_ next: any Equatable) -> Bool {
        guard let previous else {
            self.previous = next
            return false
        }
        guard !equal(previous, next) else { return false }
        self.previous = next
        revision &+= 1
        return true
    }

    private func equal(_ lhs: any Equatable, _ rhs: any Equatable) -> Bool {
        type(of: lhs) == type(of: rhs) && lhs.matches(rhs)
    }

    // Reading a derived cache must not consume a change meant for the bucket.
    func isCurrent(at revision: UInt) -> Bool {
        guard self.revision == revision, let previous else { return false }
        return equal(previous, read())
    }
}

/// A composition can lag the bucket by an observation turn. Check both the
/// key itself and changes the bucket has already handled since evaluation.
@MainActor
struct InvalidationCheckpoint {
    let keys: [InvalidationKey]
    private var revisions: [UInt] = []

    init(_ keys: [InvalidationKey]) {
        self.keys = keys
    }

    mutating func record() {
        guard !keys.isEmpty else { return }
        revisions = keys.map(\.revision)
    }

    var isCurrent: Bool {
        for index in revisions.indices where !keys[index].isCurrent(at: revisions[index]) {
            return false
        }
        return true
    }
}
