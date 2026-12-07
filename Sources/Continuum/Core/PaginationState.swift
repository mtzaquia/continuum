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

/// The current navigation state of one paginated bucket.
///
/// Initial and refresh progress is available through ``LoadState``.
public struct PaginationState: Sendable {
    /// Whether a next or previous page is currently loading.
    public let isLoading: Bool

    /// Whether the current snapshot has a cursor for a following page.
    public let hasNextPage: Bool

    /// Whether the current snapshot has a cursor for a preceding page.
    public let hasPreviousPage: Bool

    /// The latest page error, cleared at the start of page work, on refresh, or on reset.
    public let error: (any Error)?

    init(
        isLoading: Bool = false,
        hasNextPage: Bool = false,
        hasPreviousPage: Bool = false,
        error: (any Error)? = nil
    ) {
        self.isLoading = isLoading
        self.hasNextPage = hasNextPage
        self.hasPreviousPage = hasPreviousPage
        self.error = error
    }
}
