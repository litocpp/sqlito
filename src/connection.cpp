module;
#include <sqlite3.h>
#include <rstd/macro.hpp>
#include <climits>
module sqlito;
import :connection;
import :error;
import :memory;
using namespace rstd::prelude;
using namespace rstd::literals;
using rstd::sync::Arc;
using AtomicBool = rstd::sync::atomic::Atomic<bool>;
using Ordering   = rstd::sync::atomic::Ordering;

namespace sqlito
{
auto terminated(ref<str> input) noexcept(! rstd::panic_::can_unwind) -> Result<Vec<char>, Error> {
    auto bytes = Vec<char>::with_capacity(input.len() + usize(1));
    for (auto byte : input.as_bytes()) {
        if (byte == u8()) return Err(error(ErrorKind::Input, "embedded NUL"_str));
        bytes.push(static_cast<char>(byte.to_primitive()));
    }
    bytes.push('\0');
    return Ok(rstd::move(bytes));
}

auto sqlite_text(slice<u8> bytes) noexcept -> const char* {
    if (bytes.is_empty()) return "";
    [[unsafe]] { return reinterpret_cast<const char*>(bytes.as_raw_ptr()); }
}
auto sqlite_bytes(const void* pointer, usize length) noexcept -> slice<u8> {
    if (length == usize()) return {};
    [[unsafe]] {
        return slice<u8>::from_raw_parts(static_cast<const rstd::byte*>(pointer), length);
    }
}
auto sqlite_transient() noexcept -> sqlite3_destructor_type {
    // SQLite treats this sentinel as a request to copy the supplied bytes.
    [[unsafe]] { return SQLITE_TRANSIENT; }
}
auto sqlite_tail_offset(const char* input, const char* tail) noexcept -> usize {
    // Successful prepare returns a tail within the supplied NUL-terminated input.
    [[unsafe]] { return usize(static_cast<rstd::size_t>(tail - input)); }
}

using alloc::boxed::Box;
template<class T>
auto sqlite_context(void* raw) noexcept -> T& {
    // SQLite gives each callback the pointer installed at registration.
    [[unsafe]] { return *static_cast<T*>(raw); }
}
template<class T>
void delete_sqlite_context(void* raw) noexcept {
    [[unsafe]] { (void)Box<T>::from_raw(mut_ptr<T>::from_raw_parts(static_cast<T*>(raw))); }
}

struct StatementNode {
    sqlite3_stmt*              statement {};
    Option<Box<StatementNode>> next;
};
struct BlobNode {
    sqlite3_blob*         blob {};
    Option<Box<BlobNode>> next;
};
struct CallbackState {
    Option<Cancellation>    cancellation;
    Option<CallbackFailure> failure;
    bool                    control_allowed {};

    auto cancelled() const noexcept -> bool {
        return cancellation.is_some() && cancellation->cancelled();
    }
};

auto database_error(DatabaseState& db, int code) noexcept(! rstd::panic_::can_unwind) -> Error;
struct DatabaseState {
    MemoryLease        memory;
    sqlite3*           handle;
    unsigned long long active {}, generation {};
    unsigned long long statements {}, blobs {};
    bool               poisoned {};
    CallbackState      callbacks;
    explicit DatabaseState(OpenedDatabase value)
        : memory(rstd::move(value.memory)), handle(value.handle) {}
    auto cancelled() const noexcept -> bool { return callbacks.cancelled(); }
    auto valid(unsigned long long token) noexcept -> bool {
        if (! handle || poisoned) return false;
        if (active && sqlite3_get_autocommit(handle)) active = 0;
        return active == token;
    }
    auto control(const char* sql) noexcept(! rstd::panic_::can_unwind) -> Result<empty, Error> {
        callbacks.control_allowed = true;
        callbacks.failure         = None();
        int code                  = sqlite3_exec(handle, sql, nullptr, nullptr, nullptr);
        callbacks.control_allowed = false;
        if (code != SQLITE_OK) return Err(database_error(*this, code));
        callbacks.failure = None();
        return Ok(empty {});
    }
    auto close_blob(Box<BlobNode> node) -> int {
        int code = sqlite3_blob_close(node->blob);
        --blobs;
        return code;
    }
    ~DatabaseState() {
        if (handle) (void)sqlite3_close_v2(handle);
    }
};

struct DatabaseCall;
struct Database {
private:
    friend struct DatabaseCall;
    struct Gate {
        // A call takes the state out of the gate while invoking SQLite.
        Option<Box<DatabaseState>> available;
        unsigned long long         pending_rollback {};
        Option<Box<StatementNode>> deferred;
        Option<Box<BlobNode>>      deferred_blobs;
    };
    rstd::sync::Mutex<Gate> gate;
    rstd::sync::Condvar     gate_changed;

    auto acquire(bool wait) const noexcept(! rstd::panic_::can_unwind)
        -> Option<Box<DatabaseState>> {
        auto entry = gate.lock().unwrap();
        if (wait)
            gate_changed.wait_while(entry, [](const Gate& value) {
                return value.available.is_none();
            });
        return entry->available.take();
    }

public:
    explicit Database(OpenedDatabase value)
        : gate(Gate { .available = Some(Box<DatabaseState>::make(rstd::move(value))) }) {}

    void release_statement(Box<StatementNode> node) const {
        Option<Box<DatabaseState>> owner;
        {
            auto state      = gate.lock().unwrap();
            node->next      = state->deferred.take();
            state->deferred = Some(rstd::move(node));
            owner           = state->available.take();
        }
        if (owner) drain(owner.take().unwrap());
    }
    void release_blob(Box<BlobNode> node) const {
        Option<Box<DatabaseState>> owner;
        {
            auto state            = gate.lock().unwrap();
            node->next            = state->deferred_blobs.take();
            state->deferred_blobs = Some(rstd::move(node));
            owner                 = state->available.take();
        }
        if (owner) drain(owner.take().unwrap());
    }
    void defer_rollback(unsigned long long token) const {
        Option<Box<DatabaseState>> owner;
        {
            auto state = gate.lock().unwrap();
            if (token > state->pending_rollback) state->pending_rollback = token;
            owner = state->available.take();
        }
        if (owner) drain(owner.take().unwrap());
    }

private:
    auto drain(Box<DatabaseState> owner) const noexcept(! rstd::panic_::can_unwind) -> bool {
        auto& db          = *owner;
        bool  rolled_back = false;
        for (;;) {
            unsigned long long         token {};
            Option<Box<StatementNode>> node;
            Option<Box<BlobNode>>      blob;
            {
                auto state = gate.lock().unwrap();
                token      = rstd::exchange(state->pending_rollback, 0ULL);
                if (! token && state->deferred) {
                    node            = state->deferred.take();
                    state->deferred = (*node)->next.take();
                } else if (! token && state->deferred_blobs) {
                    blob                  = state->deferred_blobs.take();
                    state->deferred_blobs = (*blob)->next.take();
                }
                if (! token && ! node && ! blob) {
                    state->available = Some(rstd::move(owner));
                    gate_changed.notify_all();
                    return rolled_back;
                }
            }
            if (token) {
                if (db.active == token && ! sqlite3_get_autocommit(db.handle)) {
                    rolled_back                  = true;
                    db.callbacks.control_allowed = true;
                    db.callbacks.failure         = None();
                    int code = sqlite3_exec(db.handle, "ROLLBACK", nullptr, nullptr, nullptr);
                    db.callbacks.control_allowed = false;
                    if (code != SQLITE_OK) db.poisoned = true;
                    db.callbacks.failure = None();
                    if (sqlite3_get_autocommit(db.handle)) db.active = 0;
                }
            }
            if (node) {
                db.callbacks.failure = None();
                (void)sqlite3_finalize((*node)->statement);
                db.callbacks.failure = None();
                --db.statements;
            }
            if (blob) {
                db.callbacks.failure = None();
                (void)db.close_blob(blob.take().unwrap());
                db.callbacks.failure = None();
            }
        }
    }
};
auto database_error(DatabaseState& db, int code) noexcept(! rstd::panic_::can_unwind) -> Error {
    return database_error(db.handle, code, db.callbacks.failure.take());
}
struct DatabaseCall {
private:
    Arc<Database>              owner_;
    Option<Box<DatabaseState>> state_;

public:
    explicit DatabaseCall(const Arc<Database>& owner,
                          bool                 wait = false) noexcept(! rstd::panic_::can_unwind)
        : owner_(owner.clone()), state_(owner_->acquire(wait)) {}
    DatabaseCall(const DatabaseCall&)                    = delete;
    auto operator=(const DatabaseCall&) -> DatabaseCall& = delete;

    auto entered() const noexcept -> bool { return state_.is_some(); }
    auto state() noexcept [[clang::lifetimebound]] -> DatabaseState& { return **state_; }
    auto operator->() noexcept [[clang::lifetimebound]] -> DatabaseState* { return &state(); }
    auto rollback_pending() -> bool {
        auto& db   = state();
        auto  gate = owner_->gate.lock().unwrap();
        if (db.active && sqlite3_get_autocommit(db.handle)) db.active = 0;
        return db.active && gate->pending_rollback == db.active;
    }
    auto finish() noexcept(! rstd::panic_::can_unwind) -> bool {
        if (! entered()) return false;
        return owner_->drain(state_.take().unwrap());
    }
    ~DatabaseCall() { (void)finish(); }
};
template<class T>
auto complete(DatabaseCall&    call,
              Result<T, Error> value) noexcept(! rstd::panic_::can_unwind &&
                                               rstd::mtp::noex_move_v<Result<T, Error>>)
    -> Result<T, Error> {
    if (value.is_err()) return rstd::move(value);
    if (call.finish())
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    return rstd::move(value);
}
// SQLite runs these callbacks within the active connection call, including finalization.
// The heap allocation keeps the context address stable when the gate transfers ownership.
struct FtsContext {
    CallbackState&             callbacks;
    rstd::sync::Weak<FtsOwner> owner;
};
struct ScalarContext {
    CallbackState&                callbacks;
    rstd::sync::Weak<ScalarOwner> owner;
};
struct FtsInstance {
    CallbackState&                  callbacks;
    rstd::sync::Weak<FtsOwner>      owner;
    rstd::sync::Weak<FtsTokenOwner> tokenizer;
    usize                           index;
};
} // namespace sqlito

namespace sqlito
{
auto copy_fts_failure(const FtsFailure& value) -> FtsFailure {
    return { value.kind, value.code, value.message.clone() };
}
auto FtsTokenSink::emit(slice<u8> token, usize start, usize end, bool colocated) noexcept
    -> Result<empty, FtsFailure> {
    if (failure_.is_some()) return Err(copy_fts_failure(*failure_));
    if (cancel_ && cancel_->cancelled())
        failure_ = Some(FtsFailure {
            ErrorKind::Cancelled, SQLITE_INTERRUPT, String::make("operation cancelled"_str) });
    else if (start > end || end > input_size_ || token.len() > usize(INT_MAX) ||
             (emitted_ && start < previous_start_) || (colocated && ! emitted_))
        failure_ = Some(FtsFailure {
            ErrorKind::Input, SQLITE_ERROR, String::make("invalid token range or flags"_str) });
    if (failure_.is_some()) return Err(copy_fts_failure(*failure_));
    int code;
    [[unsafe]] {
        code = emit_(context_,
                     colocated ? FTS5_TOKEN_COLOCATED : 0,
                     sqlite_text(token),
                     int(token.len().to_primitive()),
                     int(start.to_primitive()),
                     int(end.to_primitive()));
    }
    if (code != SQLITE_OK) {
        failure_ = Some(FtsFailure {
            ErrorKind::Database, code, String::make("FTS5 token callback failed"_str) });
        return Err(copy_fts_failure(*failure_));
    }
    emitted_        = true;
    previous_start_ = start;
    return Ok(empty {});
}
struct FtsAdapter {
    static auto create(void* raw, const char** args, int count, Fts5Tokenizer** out) noexcept
        -> int {
        auto& context   = sqlite_context<FtsContext>(raw);
        auto& callbacks = context.callbacks;
        if (callbacks.cancelled()) return SQLITE_INTERRUPT;
        auto owner = context.owner.upgrade();
        if (! owner) {
            callbacks.failure = Some(FtsFailure {
                ErrorKind::State, SQLITE_ABORT, String::make("FTS registration expired"_str) });
            return SQLITE_ABORT;
        }
        if (count < 0) return SQLITE_MISUSE;
        auto allocated = Vec<slice<u8>>::try_with_capacity(usize(count));
        if (allocated.is_err()) return SQLITE_NOMEM;
        auto arguments = rstd::move(allocated).unwrap();
        for (int i = 0; i < count; ++i) {
            slice<u8> argument;
            [[unsafe]] { argument = rstd::ffi::CStr::from_ptr(args[i]).to_bytes(); }
            arguments.push(rstd::move(argument));
        }
        FtsArguments input(arguments.as_slice());
        auto         created = [&] {
            auto factory = owner->factory.lock().unwrap();
            return (*factory)(input);
        }();
        if (created.is_err()) {
            auto failure = rstd::move(created).unwrap_err();
            int  code    = failure.kind == ErrorKind::Cancelled ? SQLITE_INTERRUPT : SQLITE_ERROR;
            callbacks.failure = Some(rstd::move(failure));
            return code;
        }
        auto token = Arc<FtsTokenOwner>::try_make(rstd::move(created).unwrap());
        if (token.is_err()) return SQLITE_NOMEM;
        auto  tokenizer = rstd::move(token).unwrap();
        auto  instances = owner->instances.lock().unwrap();
        usize index {};
        while (index < instances->len() && (*instances)[index].is_some()) ++index;
        if (index == instances->len()) {
            if (instances->try_reserve(usize(1)).is_err()) return SQLITE_NOMEM;
            instances->push(None());
        }
        auto instance = alloc::boxed::Box<FtsInstance>::try_make(
            FtsInstance { callbacks, owner.downgrade(), tokenizer.downgrade(), index });
        if (instance.is_err()) return SQLITE_NOMEM;
        (*instances)[index] = Some(rstd::move(tokenizer));
        [[unsafe]] {
            *out = reinterpret_cast<Fts5Tokenizer*>(
                rstd::move(instance).unwrap().into_raw().as_raw_ptr());
        }
        return SQLITE_OK;
    }
    static void destroy(Fts5Tokenizer* raw) noexcept {
        auto instance = [&] {
            [[unsafe]] {
                return Box<FtsInstance>::from_raw(
                    mut_ptr<FtsInstance>::from_raw_parts(reinterpret_cast<FtsInstance*>(raw)));
            }
        }();
        auto owner = instance->owner.upgrade();
        if (owner) {
            auto tokenizer = [&] {
                auto instances = owner->instances.lock().unwrap();
                return instance->index < instances->len() ? (*instances)[instance->index].take()
                                                          : None<Arc<FtsTokenOwner>>();
            }();
        }
    }
    static auto tokenize(Fts5Tokenizer* raw,
                         void*          context,
                         int            flags,
                         const char*    text,
                         int            size,
                         const char*    locale,
                         int            locale_size,
                         int (*emit)(void*, int, const char*, int, int, int)) noexcept -> int {
        auto& instance  = sqlite_context<FtsInstance>(raw);
        auto& callbacks = instance.callbacks;
        if (callbacks.cancelled()) return SQLITE_INTERRUPT;
        auto owner = instance.owner.upgrade();
        auto token = instance.tokenizer.upgrade();
        if (! owner || ! token) {
            callbacks.failure = Some(FtsFailure {
                ErrorKind::State, SQLITE_ABORT, String::make("FTS registration expired"_str) });
            return SQLITE_ABORT;
        }
        if (size < 0 || locale_size < 0 || (! text && size) || (! locale && locale_size) || ! emit)
            return SQLITE_MISUSE;
        FtsMode mode;
        switch (flags) {
        case FTS5_TOKENIZE_DOCUMENT: mode = FtsMode::Document; break;
        case FTS5_TOKENIZE_QUERY: mode = FtsMode::Query; break;
        case FTS5_TOKENIZE_QUERY | FTS5_TOKENIZE_PREFIX: mode = FtsMode::QueryPrefix; break;
        case FTS5_TOKENIZE_AUX: mode = FtsMode::Auxiliary; break;
        default: return SQLITE_MISUSE;
        }
        auto text_bytes = sqlite_bytes(text, usize(size));
        auto locale_bytes =
            locale ? Some(sqlite_bytes(locale, usize(locale_size))) : None<slice<u8>>();
        auto         cancellation = callbacks.cancellation.as_ref();
        FtsInput     input(text_bytes, mode, locale_bytes, cancellation);
        FtsTokenSink sink(cancellation, context, emit, usize(size));
        auto         result = [&] {
            auto tokenizer = token->tokenizer.lock().unwrap();
            return (*tokenizer)(input, sink);
        }();
        if (sink.failure_.is_some()) {
            auto failure      = sink.failure_.take().unwrap();
            int  code         = failure.code;
            callbacks.failure = Some(rstd::move(failure));
            return code;
        }
        if (result.is_err()) {
            auto failure = rstd::move(result).unwrap_err();
            int  code    = failure.kind == ErrorKind::Cancelled ? SQLITE_INTERRUPT : SQLITE_ERROR;
            callbacks.failure = Some(rstd::move(failure));
            return code;
        }
        return callbacks.cancelled() ? SQLITE_INTERRUPT : SQLITE_OK;
    }
};
struct ScalarAdapter {
    static void fail(sqlite3_context* context, const CallbackFailure& failure, int code) noexcept {
        auto bytes = failure.message.as_str().as_bytes();
        if (bytes.len() > usize(INT_MAX)) {
            if (code == SQLITE_INTERRUPT)
                sqlite3_result_error_code(context, code);
            else
                sqlite3_result_error_toobig(context);
            return;
        }
        auto text = sqlite_text(bytes);
        sqlite3_result_error(context, text, int(bytes.len().to_primitive()));
        if (code != SQLITE_ERROR) sqlite3_result_error_code(context, code);
    }
    static void invoke(sqlite3_context* context, int count, sqlite3_value** args) noexcept {
        auto& registration = sqlite_context<ScalarContext>(sqlite3_user_data(context));
        auto& callbacks    = registration.callbacks;
        if (callbacks.cancelled()) {
            sqlite3_result_error_code(context, SQLITE_INTERRUPT);
            return;
        }
        auto owner = registration.owner.upgrade();
        if (! owner) {
            CallbackFailure failure { ErrorKind::State,
                                      SQLITE_ABORT,
                                      String::make("scalar registration expired"_str) };
            fail(context, failure, SQLITE_ABORT);
            callbacks.failure = Some(rstd::move(failure));
            return;
        }
        if (count != 1 || ! args) {
            sqlite3_result_error_code(context, SQLITE_MISUSE);
            return;
        }
        sqlite3_value* argument;
        [[unsafe]] { argument = args[0]; }
        if (! argument) {
            sqlite3_result_error_code(context, SQLITE_MISUSE);
            return;
        }
        Option<slice<u8>> value;
        if (sqlite3_value_type(argument) != SQLITE_NULL) {
            auto bytes = sqlite3_value_text(argument);
            if (! bytes) {
                sqlite3_result_error_nomem(context);
                return;
            }
            int length = sqlite3_value_bytes(argument);
            value      = Some(sqlite_bytes(bytes, usize(length)));
        }
        auto        cancellation = callbacks.cancellation.as_ref();
        ScalarInput input(value, cancellation);
        auto        result = [&] {
            auto function = owner->function.lock().unwrap();
            return (*function)(input);
        }();
        if (result.is_err()) {
            auto failure = rstd::move(result).unwrap_err();
            int  code    = failure.kind == ErrorKind::Cancelled ? SQLITE_INTERRUPT : SQLITE_ERROR;
            fail(context, failure, code);
            callbacks.failure = Some(rstd::move(failure));
            return;
        }
        if (callbacks.cancelled()) {
            sqlite3_result_error_code(context, SQLITE_INTERRUPT);
            return;
        }
        auto result_value = rstd::move(result).unwrap();
        if (result_value.is_none()) {
            sqlite3_result_null(context);
            return;
        }
        auto text  = rstd::move(result_value).unwrap();
        auto bytes = text.as_str().as_bytes();
        auto ptr   = sqlite_text(bytes);
        sqlite3_result_text64(
            context, ptr, bytes.len().to_primitive(), sqlite_transient(), SQLITE_UTF8);
    }
};
} // namespace sqlito

namespace sqlito
{
auto execute_batch_owned(const Arc<Database>& db, ref<str> sql, unsigned long long token)
    -> Result<empty, Error> {
    if (! db) return Err(error(ErrorKind::State, "session is unavailable"_str));
    DatabaseCall call(db);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(token)) return Err(error(ErrorKind::State, "session is unavailable"_str));
    auto bytes = rstd_try(terminated(sql));
    auto input = bytes.as_slice();
    while (input.len() > usize(1)) {
        if (! call->valid(token)) return Err(error(ErrorKind::State, "session is unavailable"_str));
        if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
        sqlite3_stmt* statement = nullptr;
        const char*   tail      = nullptr;
        call->callbacks.failure = None();
        auto code = sqlite3_prepare_v2(call->handle, input.as_raw_ptr(), -1, &statement, &tail);
        struct Finalize {
            sqlite3_stmt* statement;
            ~Finalize() {
                if (statement) (void)sqlite3_finalize(statement);
            }
        } cleanup { statement };
        if (code != SQLITE_OK) return Err(database_error(call.state(), code));
        if (call.rollback_pending())
            return Err(error(ErrorKind::State, "transaction released during operation"_str));
        auto consumed = sqlite_tail_offset(input.as_raw_ptr(), tail);
        if (consumed == usize())
            return Err(error(ErrorKind::Input, "SQL parser made no progress"_str));
        input = input.subslice(consumed, input.len() - consumed);
        if (! statement) continue;
        if (sqlite3_bind_parameter_count(statement) != 0)
            return Err(error(ErrorKind::Unbound, "batch statements cannot contain parameters"_str));
        do {
            call->callbacks.failure = None();
            code                    = sqlite3_step(statement);
        } while (code == SQLITE_ROW);
        if (code != SQLITE_DONE) return Err(database_error(call.state(), code));
        if (call.rollback_pending())
            return Err(error(ErrorKind::State, "transaction released during operation"_str));
    }
    if (call.finish())
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    return Ok(empty {});
}

} // namespace sqlito

namespace sqlito
{
Connection::Connection(Arc<Database> db): database_(rstd::move(db)) {
}
Connection::Connection(Connection&&) noexcept                    = default;
auto Connection::operator=(Connection&&) noexcept -> Connection& = default;
Connection::~Connection()                                        = default;

auto Connection::enter_run(const Cancellation& cancel) -> Result<RunScope, Error> {
    if (! database_) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    {
        DatabaseCall call(database_);
        if (! call.entered() || ! call->valid(0) || call->callbacks.cancellation.is_some())
            return Err(error(ErrorKind::State, "connection is unavailable"_str));
        if (cancel.cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
        call->callbacks.cancellation = Some(cancel.clone());
        sqlite3_progress_handler(
            call->handle,
            1000,
            [](void* context) noexcept {
                const auto& callbacks = sqlite_context<const CallbackState>(context);
                return ! callbacks.control_allowed && callbacks.cancelled() ? 1 : 0;
            },
            &call->callbacks);
    }
    return Ok(RunScope(database_.clone()));
}

Connection::RunScope::RunScope(Arc<Database> owner): database(rstd::move(owner)) {
}
Connection::RunScope::RunScope(RunScope&&) noexcept = default;
Connection::RunScope::~RunScope() {
    if (! database) return;
    DatabaseCall call(database, true);
    sqlite3_progress_handler(call->handle, 0, nullptr, nullptr);
    call->callbacks.cancellation = None();
}

Blob::Blob(Arc<Database> db, Box<BlobNode> node, unsigned long long token, BlobMode mode)
    : database_(rstd::move(db)),
      node_(Some(rstd::move(node))),
      token_(token),
      mode_(mode),
      length_(usize(sqlite3_blob_bytes((*node_)->blob))) {
}

auto Blob::ready(DatabaseState& db) -> Result<empty, Error> {
    if (! node_ || ! db.valid(token_))
        return Err(error(ErrorKind::State, "blob session is not active"_str));
    if (db.cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    return Ok(empty {});
}

auto Blob::range(usize count, usize offset) const -> Result<empty, Error> {
    if (offset > length_ || count > length_ - offset)
        return Err(error(ErrorKind::Range, "blob range out of bounds"_str));
    return Ok(empty {});
}

auto Blob::open_owned(const Arc<Database>& database,
                      ref<str>             schema,
                      ref<str>             table,
                      ref<str>             column,
                      i64                  row_id,
                      BlobMode             mode,
                      unsigned long long   token) -> Result<Blob, Error> {
    if (! database) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    DatabaseCall call(database);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(token)) return Err(error(ErrorKind::State, "blob session is not active"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (mode != BlobMode::ReadOnly && mode != BlobMode::ReadWrite)
        return Err(error(ErrorKind::Input, "invalid blob mode"_str));
    if (schema.is_empty() || table.is_empty() || column.is_empty())
        return Err(error(ErrorKind::Input, "empty blob identifier"_str));
    auto          schema_name = rstd_try(terminated(schema));
    auto          table_name  = rstd_try(terminated(table));
    auto          column_name = rstd_try(terminated(column));
    sqlite3_blob* handle      = nullptr;
    call->callbacks.failure   = None();
    int code                  = sqlite3_blob_open(call->handle,
                                                  schema_name.data(),
                                                  table_name.data(),
                                                  column_name.data(),
                                                  row_id.to_primitive(),
                                                  mode == BlobMode::ReadWrite ? 1 : 0,
                                                  &handle);
    if (code != SQLITE_OK) {
        auto failure = database_error(call.state(), code);
        if (handle) (void)sqlite3_blob_close(handle);
        return Err(rstd::move(failure));
    }
    if (call.rollback_pending()) {
        (void)sqlite3_blob_close(handle);
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    }
    auto node = alloc::boxed::Box<BlobNode>::try_make(BlobNode { handle, None() });
    if (node.is_err()) {
        (void)sqlite3_blob_close(handle);
        return Err(database_error(call->handle, SQLITE_NOMEM));
    }
    ++call->blobs;
    auto value = Blob(database.clone(), rstd::move(node).unwrap(), token, mode);
    if (call.finish())
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    return Ok(rstd::move(value));
}

Blob::Blob(Blob&& other) noexcept
    : database_(rstd::move(other.database_)),
      node_(other.node_.take()),
      token_(other.token_),
      mode_(other.mode_),
      length_(other.length_) {
}

auto Blob::operator=(Blob&& other) noexcept -> Blob& {
    if (this != &other) {
        if (node_) database_->release_blob(node_.take().unwrap());
        database_ = rstd::move(other.database_);
        node_     = other.node_.take();
        token_    = other.token_;
        mode_     = other.mode_;
        length_   = other.length_;
    }
    return *this;
}

Blob::~Blob() {
    if (node_) database_->release_blob(node_.take().unwrap());
}

auto Blob::len() -> Result<usize, Error> {
    if (! database_) return Err(error(ErrorKind::State, "blob is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    rstd_try(ready(call.state()));
    return complete(call, Result<usize, Error>(Ok(length_)));
}

auto Blob::read_at(mut_ref<u8[]> buffer, usize offset) -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "blob is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    rstd_try(ready(call.state()));
    rstd_try(range(buffer.len(), offset));
    unsigned char unused {};
    void*         target =
        buffer.is_empty() ? static_cast<void*>(&unused) : static_cast<void*>(buffer.as_raw_ptr());
    call->callbacks.failure = None();
    int code                = sqlite3_blob_read(
        (*node_)->blob, target, int(buffer.len().to_primitive()), int(offset.to_primitive()));
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    return complete(call, Result<empty, Error>(Ok(empty {})));
}

auto Blob::write_at(slice<u8> buffer, usize offset) -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "blob is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    rstd_try(ready(call.state()));
    if (mode_ != BlobMode::ReadWrite) return Err(error(ErrorKind::State, "blob is read-only"_str));
    rstd_try(range(buffer.len(), offset));
    const void* source      = buffer.is_empty() ? static_cast<const void*>("")
                                                : static_cast<const void*>(buffer.as_raw_ptr());
    call->callbacks.failure = None();
    int code                = sqlite3_blob_write(
        (*node_)->blob, source, int(buffer.len().to_primitive()), int(offset.to_primitive()));
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    return complete(call, Result<empty, Error>(Ok(empty {})));
}

auto Blob::close() -> Result<empty, Error> {
    if (! node_) return Ok(empty {});
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    call->callbacks.failure = None();
    int code                = call->close_blob(node_.take().unwrap());
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    return complete(call, Result<empty, Error>(Ok(empty {})));
}

Statement::Statement(Arc<Database>      db,
                     sqlite3_stmt*      stmt,
                     Box<StatementNode> node,
                     unsigned long long token) noexcept(! rstd::panic_::can_unwind)
    : database_(rstd::move(db)), handle_(stmt), node_(Some(rstd::move(node))), token_(token) {
    for (int i = 0; i < sqlite3_bind_parameter_count(stmt); ++i) bound_.push(false);
}

auto Statement::binding(DatabaseState& db, usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<int, Error> {
    if (! handle_ || ! db.valid(token_) || state_ != State::Ready)
        return Err(error(ErrorKind::State, "statement is not ready to bind"_str));
    if (index == usize() || index > bound_.len())
        return Err(error(ErrorKind::Range, "parameter index out of range"_str));
    return Ok(int(index.to_primitive()));
}

auto Statement::bound(const DatabaseState& db,
                      usize                index,
                      int code) noexcept(! rstd::panic_::can_unwind) -> Result<empty, Error> {
    if (code != SQLITE_OK) return Err(database_error(db.handle, code));
    bound_[index - usize(1)] = true;
    return Ok(empty {});
}

auto Statement::column(DatabaseState& db, usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<int, Error> {
    if (! handle_ || ! db.valid(token_) || state_ != State::Row)
        return Err(error(ErrorKind::State, "no current row"_str));
    if (index >= usize(sqlite3_column_count(handle_)))
        return Err(error(ErrorKind::Range, "column index out of range"_str));
    return Ok(int(index.to_primitive()));
}

Statement::Statement(Statement&& other) noexcept
    : database_(rstd::move(other.database_)),
      handle_(rstd::exchange(other.handle_, nullptr)),
      node_(other.node_.take()),
      token_(other.token_),
      state_(other.state_),
      bound_(rstd::move(other.bound_)) {
}

auto Statement::operator=(Statement&& other) noexcept -> Statement& {
    if (this != &other) {
        if (node_) database_->release_statement(node_.take().unwrap());
        database_ = rstd::move(other.database_);
        handle_   = rstd::exchange(other.handle_, nullptr);
        node_     = other.node_.take();
        token_    = other.token_;
        state_    = other.state_;
        bound_    = rstd::move(other.bound_);
    }
    return *this;
}

Statement::~Statement() {
    if (node_) database_->release_statement(node_.take().unwrap());
}

auto Statement::bind(usize index, i64 value) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(binding(call.state(), index));
    return complete(
        call, bound(call.state(), index, sqlite3_bind_int64(handle_, slot, value.to_primitive())));
}

auto Statement::bind(usize index, double value) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(binding(call.state(), index));
    return complete(call, bound(call.state(), index, sqlite3_bind_double(handle_, slot, value)));
}

auto Statement::bind_text(usize index, ref<str> value) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(binding(call.state(), index));
    auto ptr  = sqlite_text(value.as_bytes());
    return complete(
        call,
        bound(
            call.state(),
            index,
            sqlite3_bind_text64(
                handle_, slot, ptr, value.len().to_primitive(), sqlite_transient(), SQLITE_UTF8)));
}

auto Statement::bind_blob(usize index, slice<u8> value) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto        slot = rstd_try(binding(call.state(), index));
    const void* ptr  = value.is_empty() ? static_cast<const void*>("")
                                        : static_cast<const void*>(value.as_raw_ptr());
    return complete(call,
                    bound(call.state(),
                          index,
                          sqlite3_bind_blob64(
                              handle_, slot, ptr, value.len().to_primitive(), sqlite_transient())));
}

auto Statement::bind_null(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(binding(call.state(), index));
    return complete(call, bound(call.state(), index, sqlite3_bind_null(handle_, slot)));
}

auto Statement::step() noexcept(! rstd::panic_::can_unwind) -> Result<Step, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! handle_ || ! call->valid(token_) || (state_ != State::Ready && state_ != State::Row))
        return Err(error(ErrorKind::State, "statement requires reset"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    for (bool present : bound_)
        if (! present) return Err(error(ErrorKind::Unbound, "parameter is not bound"_str));
    call->callbacks.failure = None();
    int code                = sqlite3_step(handle_);
    if (code != SQLITE_ROW && code != SQLITE_DONE) {
        state_ = State::Failed;
        return Err(database_error(call.state(), code));
    }
    if (call.finish()) {
        state_ = State::Failed;
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    }
    if (code == SQLITE_ROW) {
        state_ = State::Row;
        return Ok(Step::Row);
    }
    if (code == SQLITE_DONE) {
        state_ = State::Done;
        return Ok(Step::Done);
    }
    return Err(error(ErrorKind::State, "unexpected SQLite step result"_str));
}

auto Statement::reset() noexcept(! rstd::panic_::can_unwind) -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! handle_ || ! call->valid(token_))
        return Err(error(ErrorKind::State, "moved statement"_str));
    call->callbacks.failure = None();
    int code                = sqlite3_reset(handle_);
    (void)sqlite3_clear_bindings(handle_);
    for (auto& present : bound_) present = false;
    state_ = State::Ready;
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    call->callbacks.failure = None();
    return complete(call, Result<empty, Error>(Ok(empty {})));
}

auto Statement::column_type(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<ColumnType, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto       slot = rstd_try(column(call.state(), index));
    ColumnType type;
    switch (sqlite3_column_type(handle_, slot)) {
    case SQLITE_NULL: type = ColumnType::Null; break;
    case SQLITE_INTEGER: type = ColumnType::Integer; break;
    case SQLITE_FLOAT: type = ColumnType::Real; break;
    case SQLITE_TEXT: type = ColumnType::Text; break;
    case SQLITE_BLOB: type = ColumnType::Blob; break;
    default: return Err(error(ErrorKind::Type, "unknown column type"_str));
    }
    return complete(call, Result<ColumnType, Error>(Ok(type)));
}

auto Statement::integer(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<Option<i64>, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(column(call.state(), index));
    int  type = sqlite3_column_type(handle_, slot);
    if (type == SQLITE_NULL)
        return complete(call, Result<Option<i64>, Error>(Ok<Option<i64>>(None())));
    if (type != SQLITE_INTEGER) return Err(error(ErrorKind::Type, "column is not an integer"_str));
    return complete(call,
                    Result<Option<i64>, Error>(Ok(Some(i64(sqlite3_column_int64(handle_, slot))))));
}

auto Statement::real(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<Option<double>, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(column(call.state(), index));
    int  type = sqlite3_column_type(handle_, slot);
    if (type == SQLITE_NULL)
        return complete(call, Result<Option<double>, Error>(Ok<Option<double>>(None())));
    if (type != SQLITE_FLOAT) return Err(error(ErrorKind::Type, "column is not real"_str));
    return complete(call,
                    Result<Option<double>, Error>(Ok(Some(sqlite3_column_double(handle_, slot)))));
}

auto Statement::blob(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<Option<Vec<u8>>, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(column(call.state(), index));
    int  type = sqlite3_column_type(handle_, slot);
    if (type == SQLITE_NULL)
        return complete(call, Result<Option<Vec<u8>>, Error>(Ok<Option<Vec<u8>>>(None())));
    if (type != SQLITE_BLOB) return Err(error(ErrorKind::Type, "column is not a blob"_str));
    auto ptr = sqlite3_column_blob(handle_, slot);
    if (! ptr) {
        auto code = sqlite3_errcode(call->handle);
        if (code == SQLITE_NOMEM) return Err(database_error(call->handle, code));
        return complete(call, Result<Option<Vec<u8>>, Error>(Ok(Some(Vec<u8> {}))));
    }
    auto length = usize(sqlite3_column_bytes(handle_, slot));
    auto bytes  = sqlite_bytes(ptr, length);
    auto value  = Vec<u8>::with_capacity(length);
    for (auto byte : bytes) value.push(rstd::move(byte));
    return complete(call, Result<Option<Vec<u8>>, Error>(Ok(Some(rstd::move(value)))));
}

auto Statement::text(usize index) noexcept(! rstd::panic_::can_unwind)
    -> Result<Option<String>, Error> {
    if (! database_) return Err(error(ErrorKind::State, "statement is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    auto slot = rstd_try(column(call.state(), index));
    int  type = sqlite3_column_type(handle_, slot);
    if (type == SQLITE_NULL)
        return complete(call, Result<Option<String>, Error>(Ok<Option<String>>(None())));
    if (type != SQLITE_TEXT) return Err(error(ErrorKind::Type, "column is not text"_str));
    auto ptr = sqlite3_column_text(handle_, slot);
    if (! ptr) return Err(database_error(call->handle, SQLITE_NOMEM));
    auto bytes = sqlite_bytes(ptr, usize(sqlite3_column_bytes(handle_, slot)));
    auto value =
        rstd_try(rstd::str_::from_utf8(bytes), error(ErrorKind::Type, "text is not UTF-8"_str));
    return complete(call, Result<Option<String>, Error>(Ok(Some(String::make(value)))));
}

auto Connection::open(ref<str> path, OpenMode mode) -> Result<Connection, Error> {
    int flags = SQLITE_OPEN_FULLMUTEX;
    switch (mode) {
    case OpenMode::ReadOnly: flags |= SQLITE_OPEN_READONLY; break;
    case OpenMode::ReadWrite: flags |= SQLITE_OPEN_READWRITE; break;
    case OpenMode::ReadWriteCreate: flags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE; break;
    default: return Err(error(ErrorKind::Input, "invalid connection open mode"_str));
    }
    auto  name   = rstd_try(terminated(path));
    auto  opened = rstd_try(open_database(name.data(), flags));
    auto* handle = opened.handle;
    (void)sqlite3_extended_result_codes(handle, 1);
    auto         database = Arc<Database>::make(rstd::move(opened));
    DatabaseCall call(database);
    int          code = sqlite3_set_authorizer(
        handle,
        [](void* context, int action, const char*, const char*, const char*, const char*) noexcept {
            const auto allowed = sqlite_context<const bool>(context);
            return (action == SQLITE_TRANSACTION || action == SQLITE_SAVEPOINT) && ! allowed
                       ? SQLITE_DENY
                       : SQLITE_OK;
        },
        &call->callbacks.control_allowed);
    if (code != SQLITE_OK) return Err(database_error(handle, code));
    return Ok(Connection { rstd::move(database) });
}

auto Connection::close() -> Result<empty, Error> {
    if (! database_) return Ok(empty {});
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->handle) return Ok(empty {});
    if (! call->valid(0) || call->callbacks.cancellation.is_some() || call->blobs != 0)
        return Err(error(ErrorKind::State, "connection is occupied"_str));
    call->callbacks.failure = None();
    int code                = sqlite3_close(call->handle);
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    call->handle            = nullptr;
    call->callbacks.failure = None();
    call->memory.release();
    return Ok(empty {});
}

auto Connection::prepare(ref<str> sql) noexcept(! rstd::panic_::can_unwind)
    -> Result<Statement, Error> {
    return prepare_owned(database_, sql, 0);
}

auto Connection::open_blob(ref<str> schema,
                           ref<str> table,
                           ref<str> column,
                           i64      row_id,
                           BlobMode mode) -> Result<Blob, Error> {
    return Blob::open_owned(database_, schema, table, column, row_id, mode, 0);
}

auto Connection::register_or_replace_fts5_tokenizer(String name, FtsFactory factory)
    -> Result<FtsRegistration, Error> {
    if (! database_) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(0)) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (name.is_empty()) return Err(error(ErrorKind::Input, "empty tokenizer name"_str));
    auto          bytes     = rstd_try(terminated(name.as_str()));
    sqlite3_stmt* stmt      = nullptr;
    fts5_api*     api       = nullptr;
    call->callbacks.failure = None();
    int code = sqlite3_prepare_v2(call->handle, "SELECT fts5(?1)", -1, &stmt, nullptr);
    if (code != SQLITE_OK) return Err(database_error(call->handle, code));
    code = sqlite3_bind_pointer(stmt, 1, &api, "fts5_api_ptr", nullptr);
    if (code == SQLITE_OK) {
        code = sqlite3_step(stmt);
        if (code == SQLITE_ROW) code = SQLITE_OK;
    }
    int finalized = sqlite3_finalize(stmt);
    if (code == SQLITE_OK && finalized != SQLITE_OK) code = finalized;
    if (code != SQLITE_OK) return Err(database_error(call->handle, code));
    auto register_tokenizer = [&] {
        [[unsafe]] { return api && api->iVersion >= 3 ? api->xCreateTokenizer_v2 : nullptr; }
    }();
    if (! register_tokenizer)
        return Err(error(ErrorKind::State, "FTS5 tokenizer v2 unavailable"_str));
    auto owner_result = Arc<FtsOwner>::try_make(rstd::move(factory));
    if (owner_result.is_err()) return Err(database_error(call->handle, SQLITE_NOMEM));
    auto owner = rstd::move(owner_result).unwrap();
    auto context_result =
        alloc::boxed::Box<FtsContext>::try_make(FtsContext { call->callbacks, owner.downgrade() });
    if (context_result.is_err()) return Err(database_error(call->handle, SQLITE_NOMEM));
    auto              context = rstd::move(context_result).unwrap();
    fts5_tokenizer_v2 methods { 2, FtsAdapter::create, FtsAdapter::destroy, FtsAdapter::tokenize };
    [[unsafe]] {
        code = register_tokenizer(
            api, bytes.data(), &*context, &methods, delete_sqlite_context<FtsContext>);
    }
    if (code != SQLITE_OK) return Err(database_error(call->handle, code));
    (void)rstd::move(context).into_raw();
    if (call.finish())
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    return Ok(FtsRegistration(rstd::move(owner)));
}

auto Connection::register_or_replace_scalar_function(String         name,
                                                     ScalarFunction function,
                                                     bool           deterministic)
    -> Result<ScalarRegistration, Error> {
    if (! database_) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(0)) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (name.is_empty()) return Err(error(ErrorKind::Input, "empty scalar function name"_str));
    auto bytes        = rstd_try(terminated(name.as_str()));
    auto owner_result = Arc<ScalarOwner>::try_make(rstd::move(function));
    if (owner_result.is_err()) return Err(database_error(call->handle, SQLITE_NOMEM));
    auto owner          = rstd::move(owner_result).unwrap();
    auto context_result = alloc::boxed::Box<ScalarContext>::try_make(
        ScalarContext { call->callbacks, owner.downgrade() });
    if (context_result.is_err()) return Err(database_error(call->handle, SQLITE_NOMEM));
    auto raw                = rstd::move(context_result).unwrap().into_raw().as_raw_ptr();
    call->callbacks.failure = None();
    int flags               = SQLITE_UTF8 | (deterministic ? SQLITE_DETERMINISTIC : 0);
    int code                = sqlite3_create_function_v2(call->handle,
                                                         bytes.data(),
                                                         1,
                                                         flags,
                                                         raw,
                                                         ScalarAdapter::invoke,
                                                         nullptr,
                                                         nullptr,
                                                         delete_sqlite_context<ScalarContext>);
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    if (call.finish())
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    return Ok(ScalarRegistration(rstd::move(owner)));
}

auto Connection::last_changes() -> Result<u64, Error> {
    if (! database_) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(0)) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    return complete(call,
                    Result<u64, Error>(
                        Ok(u64(static_cast<unsigned long long>(sqlite3_changes64(call->handle))))));
}

auto Connection::execute_batch(ref<str> sql) -> Result<empty, Error> {
    return execute_batch_owned(database_, sql, 0);
}

auto Connection::idle() -> bool {
    if (! database_) return false;
    DatabaseCall call(database_);
    if (! call.entered()) return false;
    return call->valid(0) && call->callbacks.cancellation.is_none() && call->statements == 0 &&
           call->blobs == 0;
}

auto Connection::cancellation() const -> Option<Cancellation> {
    if (! database_) return None();
    DatabaseCall call(database_);
    if (! call.entered() || ! call->valid(0)) return None();
    return call->callbacks.cancellation.is_some() ? Some(call->callbacks.cancellation->clone())
                                                  : None<Cancellation>();
}

auto Connection::prepare_owned(const Arc<Database>& database_,
                               ref<str>             sql,
                               unsigned long long   token) noexcept(! rstd::panic_::can_unwind)
    -> Result<Statement, Error> {
    if (! database_) return Err(error(ErrorKind::State, "closed connection"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(token)) return Err(error(ErrorKind::State, "closed connection"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (sql.len() >= usize(2147483647))
        return Err(error(ErrorKind::Input, "SQL exceeds byte limit"_str));
    auto          bytes     = rstd_try(terminated(sql));
    sqlite3_stmt* statement = nullptr;
    const char*   tail      = nullptr;
    call->callbacks.failure = None();
    int code                = sqlite3_prepare_v3(
        call->handle, bytes.data(), int(bytes.len().to_primitive()), 0, &statement, &tail);
    if (code != SQLITE_OK) return Err(database_error(call.state(), code));
    if (call.rollback_pending()) {
        (void)sqlite3_finalize(statement);
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    }
    if (! statement) return Err(error(ErrorKind::Input, "empty statement"_str));
    auto input  = bytes.as_slice();
    auto offset = sqlite_tail_offset(input.as_raw_ptr(), tail);
    for (auto byte : input.subslice(offset, input.len() - usize(1) - offset)) {
        if (byte != ' ' && byte != '\t' && byte != '\r' && byte != '\n' && byte != '\f') {
            (void)sqlite3_finalize(statement);
            return Err(error(ErrorKind::Input, "trailing SQL is not allowed"_str));
        }
    }
    auto node = alloc::boxed::Box<StatementNode>::try_make(StatementNode { statement, None() });
    if (node.is_err()) {
        (void)sqlite3_finalize(statement);
        return Err(database_error(call->handle, SQLITE_NOMEM));
    }
    ++call->statements;
    auto value = Statement { database_.clone(), statement, rstd::move(node).unwrap(), token };
    if (call.finish()) {
        return Err(error(ErrorKind::State, "transaction released during operation"_str));
    }
    return Ok(rstd::move(value));
}

Transaction::Transaction(Arc<Database> db, unsigned long long token) noexcept
    : database_(rstd::move(db)), token_(token) {
}

auto Transaction::finish(DatabaseState& db, const char* sql) noexcept(! rstd::panic_::can_unwind)
    -> Result<empty, Error> {
    if (! token_ || ! database_ || ! db.valid(token_))
        return Err(error(ErrorKind::State, "transaction is not active"_str));
    auto result = db.control(sql);
    if (sqlite3_get_autocommit(db.handle)) {
        db.active = 0;
        token_    = 0;
    }
    return result;
}

void Transaction::release() {
    if (token_ && database_) {
        database_->defer_rollback(token_);
        token_ = 0;
        return;
    }
}

Transaction::Transaction(Transaction&& other) noexcept
    : database_(rstd::move(other.database_)), token_(rstd::exchange(other.token_, 0)) {
}

auto Transaction::operator=(Transaction&& other) -> Transaction& {
    if (this != &other) {
        release();
        database_ = rstd::move(other.database_);
        token_    = rstd::exchange(other.token_, 0);
    }
    return *this;
}

Transaction::~Transaction() {
    release();
}

auto Transaction::cancellation() const -> Option<Cancellation> {
    if (! database_) return None();
    DatabaseCall call(database_);
    if (! call.entered() || ! token_ || ! call->valid(token_)) return None();
    return call->callbacks.cancellation.is_some() ? Some(call->callbacks.cancellation->clone())
                                                  : None<Cancellation>();
}

auto Transaction::prepare(ref<str> sql) noexcept(! rstd::panic_::can_unwind)
    -> Result<Statement, Error> {
    if (! token_) return Err(error(ErrorKind::State, "transaction is not active"_str));
    return Connection::prepare_owned(database_, sql, token_);
}

auto Transaction::open_blob(ref<str> schema,
                            ref<str> table,
                            ref<str> column,
                            i64      row_id,
                            BlobMode mode) -> Result<Blob, Error> {
    if (! token_) return Err(error(ErrorKind::State, "transaction is not active"_str));
    return Blob::open_owned(database_, schema, table, column, row_id, mode, token_);
}

auto Transaction::last_changes() -> Result<u64, Error> {
    if (! database_) return Err(error(ErrorKind::State, "transaction is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! token_ || ! call->valid(token_))
        return Err(error(ErrorKind::State, "transaction is not active"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    return complete(call,
                    Result<u64, Error>(
                        Ok(u64(static_cast<unsigned long long>(sqlite3_changes64(call->handle))))));
}

auto Transaction::commit() noexcept(! rstd::panic_::can_unwind) -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "transaction is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (call->blobs != 0) return Err(error(ErrorKind::State, "blob is still open"_str));
    return finish(call.state(), "COMMIT");
}

auto Transaction::rollback() noexcept(! rstd::panic_::can_unwind) -> Result<empty, Error> {
    if (! database_) return Err(error(ErrorKind::State, "transaction is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    return finish(call.state(), "ROLLBACK");
}

auto Transaction::execute_batch(ref<str> sql) -> Result<empty, Error> {
    if (! token_) return Err(error(ErrorKind::State, "transaction is not active"_str));
    return execute_batch_owned(database_, sql, token_);
}

auto Connection::begin(TransactionMode mode) noexcept(! rstd::panic_::can_unwind)
    -> Result<Transaction, Error> {
    if (! database_) return Err(error(ErrorKind::State, "connection is unavailable"_str));
    DatabaseCall call(database_);
    if (! call.entered()) return Err(error(ErrorKind::State, "connection is occupied"_str));
    if (! call->valid(0) || call->generation == ~0ULL)
        return Err(error(ErrorKind::State, "connection is unavailable"_str));
    if (call->cancelled()) return Err(error(ErrorKind::Cancelled, "operation cancelled"_str));
    if (call->blobs != 0) return Err(error(ErrorKind::State, "blob is still open"_str));
    for (auto* stmt = sqlite3_next_stmt(call->handle, nullptr); stmt;
         stmt       = sqlite3_next_stmt(call->handle, stmt))
        if (sqlite3_stmt_busy(stmt))
            return Err(error(ErrorKind::State, "statement is still active"_str));
    const char* sql = "BEGIN DEFERRED";
    switch (mode) {
    case TransactionMode::Deferred: break;
    case TransactionMode::Immediate: sql = "BEGIN IMMEDIATE"; break;
    case TransactionMode::Exclusive: sql = "BEGIN EXCLUSIVE"; break;
    default: return Err(error(ErrorKind::Input, "invalid transaction mode"_str));
    }
    rstd_try(call->control(sql));
    call->active = ++call->generation;
    return Ok(Transaction { database_.clone(), call->active });
}
} // namespace sqlito
