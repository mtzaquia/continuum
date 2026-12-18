import Continuum

/// Exercise the same public contract through both implementations. An identity
/// transform keeps the expected snapshots and mutation signatures identical.
nonisolated enum BucketForm: CaseIterable, Sendable {
    case direct
    case mapped

    @MainActor
    fileprivate func select<T>(_ direct: T, _ mapped: @autoclosure () -> T) -> T {
        switch self {
        case .direct: direct
        case .mapped: mapped()
        }
    }
}

// Preserve each configuration's capabilities at the call site. Return the actual
// bucket or mapping so Observation, iteration and composition use its own identity.
extension Bucket where Operations == Never {
    func tested(as form: BucketForm) -> any Source<Snapshot> & LocalLoading & Resetting
    where Loading == LoadingKind.Local {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & RemoteLoading & Resetting
    where Loading == LoadingKind.Remote {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & LocalLoading & Paginating & Resetting
    where Loading == LoadingKind.LocalPaginated {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & RemoteLoading & Paginating & Resetting
    where Loading == LoadingKind.RemotePaginated {
        form.select(self, Mapped(self) { $0 })
    }
}

extension Bucket where Operations: MutationSet, Operations.Snapshot == Snapshot {
    func tested(as form: BucketForm) -> any Source<Snapshot> & Mutating<Operations> & LocalLoading & Resetting
    where Loading == LoadingKind.Local {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & Mutating<Operations> & RemoteLoading & Resetting
    where Loading == LoadingKind.Remote {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & Mutating<Operations> & LocalLoading & Paginating & Resetting
    where Loading == LoadingKind.LocalPaginated {
        form.select(self, Mapped(self) { $0 })
    }

    func tested(as form: BucketForm) -> any Source<Snapshot> & Mutating<Operations> & RemoteLoading & Paginating & Resetting
    where Loading == LoadingKind.RemotePaginated {
        form.select(self, Mapped(self) { $0 })
    }
}

// Keep the original Cartesian product together when a test already varies two inputs.
nonisolated func combinations<A, B>(_ first: [A], _ second: [B]) -> [(A, B)] {
    first.flatMap { a in second.map { (a, $0) } }
}
