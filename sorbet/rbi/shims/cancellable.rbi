# typed: true

# `Durababble::Cancellable` is a type-only contract with no runtime definition.
# Every producer-side handle — stream writers, bidi channels, and their lease-
# and owner-checking wrappers — defines `cancelled?` concretely. This interface
# lets `StreamExecutionContext`/`BidiExecutionContext` hand back a `Cancellable?`
# rather than an opaque handle, so `Durababble.stream_cancelled?`/`bidi_cancelled?` can
# read the ambient handle without knowing its concrete transport.
#
# It lives purely in this shim (not in `lib/`) because `sorbet-runtime` is not a
# runtime dependency: there is nothing to `include` at load time, nothing
# performs an `is_a?(Cancellable)` check, and no includer relies on an inherited
# `cancelled?` — so a runtime module would be dead weight (and one more
# `require` ordering to get wrong). The `include`s below are what let Sorbet
# accept each concrete handle where a `Cancellable` is expected.
module Durababble
  module Cancellable
    sig { returns(T::Boolean) }
    def cancelled?; end
  end

  class ResultStream
    class Writer
      include Durababble::Cancellable
    end
  end

  class StreamDispatcher
    class LeaseCheckingWriter
      include Durababble::Cancellable
    end

    class ObjectStreamLeaseWriter
      include Durababble::Cancellable
    end
  end

  class BidiDispatcher
    class BidiLeaseChannel
      include Durababble::Cancellable
    end
  end

  module Rpc
    class StreamWriter
      include Durababble::Cancellable
    end

    class BidiChannel
      include Durababble::Cancellable
    end
  end
end
