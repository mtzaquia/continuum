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

/// The forward navigation state of one paginated bucket.
///
/// Read `isLoading` on the bucket for initial loads and refreshes.
public struct PaginationState: Sendable {
    /// Whether the next page is currently loading.
    public let isLoadingNextPage: Bool

    /// Whether the last committed page supplied a next cursor.
    /// This is false both before page one commits and after the final page.
    public let hasNextPage: Bool

    /// Creates a navigation state for a custom paginated source.
    public init(isLoadingNextPage: Bool, hasNextPage: Bool) {
        self.isLoadingNextPage = isLoadingNextPage
        self.hasNextPage = hasNextPage
    }
}
