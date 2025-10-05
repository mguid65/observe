/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_EVENT_BASE_HPP
#define MGUID65_OBSERVE_EVENT_BASE_HPP

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "observe/common.hpp"

namespace observe {

/**
 * @brief Tag for events with a compile-tag string literal tag
 * @tparam Name A @ref detail::StringLiteral representing the tag
 */
template <detail::StringLiteral Name>
struct EventTag {
  static constexpr auto Tag = Name;

  /**
   * @brief Returns the tag as a runtime string.
   * @return A std::string with the tag contents.
   */
  static std::string tag() { return std::string(Tag.view()); }
};

/**
 * @brief Empty/Null event used for default construction.
 */
struct NilEvent : EventTag<"nil"> {};

/**
 * @brief Sentinel event used for control flow (e.g., shutdown)
 */
struct SentinelEvent : EventTag<"sentinel"> {};

/**
 * @brief Generic catch-all event carrying a name and a raw byte payload
 */
struct GenericEvent : EventTag<"generic"> {
  std::string name;
  std::vector<char> raw_data;
};

/**
 * @brief Constrained type-erased event container backed by a `std::variant`.
 *
 * Holds exactly one of: `NilEvent`, `SentinelEvent`, `GenericEvent`,
 * or any of the user-specified @p EventTypes....
 *
 * A monotonic timestamp is recorded when:
 *  - the object is constructed (with `NilEvent`), or
 *  - a new concrete event is assigned (copy or move).
 *
 * The timestamp uses `std::chrono::steady_clock::now().time_since_epoch().count()`
 * (implementation-defined tick units; suitable for ordering, not wall time).
 *
 * @tparam EventTypes User-defined event types allowed in this container.
 *
 * @note Conversions/assignments are constrained so only permitted types can be
 *       stored (see @ref detail::CanHoldV).
 */
template <typename... EventTypes>
struct EventBase {
  using EventVariant = std::variant<NilEvent, SentinelEvent, GenericEvent, EventTypes...>;

  EventBase() = default;

  EventBase(const EventBase& other) = default;
  EventBase(EventBase&& other) noexcept = default;
  EventBase& operator=(const EventBase& other) = default;
  EventBase& operator=(EventBase&& other) noexcept = default;

  ~EventBase() = default;

  /**
   * @brief Construct from a concrete event.
   *
   * @tparam ConcreteEvent One of the alternatives in @ref EventVariant.
   * @param ev The concrete event to store.
   */
  template <typename ConcreteEvent>
    requires(detail::CanHoldV<ConcreteEvent, EventVariant>)
  EventBase(const ConcreteEvent& ev) : m_concrete_event{ev} {}

  /**
   * @brief Assign from a concrete event (copy), updating the timestamp.
   *
   * @tparam ConcreteEvent One of the alternatives in @ref EventVariant.
   * @param ev The event to copy into the container.
   * @return Reference to this object.
   */
  template <typename ConcreteEvent>
    requires(detail::CanHoldV<ConcreteEvent, EventVariant>)
  EventBase& operator=(const ConcreteEvent& ev) {
    m_concrete_event = ev;
    m_timestamp = std::chrono::steady_clock::now().time_since_epoch().count();
    return *this;
  }

  /**
   * @brief Assign from a concrete event (move), updating the timestamp.
   *
   * @tparam ConcreteEvent One of the alternatives in @ref EventVariant.
   * @param ev The event to move into the container.
   * @return Reference to this object.
   */
  template <typename ConcreteEvent>
    requires(detail::CanHoldV<ConcreteEvent, EventVariant>)
  EventBase& operator=(ConcreteEvent&& ev) {
    m_concrete_event = std::forward<ConcreteEvent>(ev);
    m_timestamp = std::chrono::steady_clock::now().time_since_epoch().count();
    return *this;
  }

  /**
   * @brief Returns the tag string of the currently held event.
   *
   * For user-defined events deriving from @ref EventTag, this uses `ev.tag()`.
   * @return The event tag of the active alternative.
   */
  [[nodiscard]] std::string tag() const {
    return std::visit([](const auto& ev) -> std::string { return ev.tag(); }, m_concrete_event);
  }

  /**
   * @brief Access the underlying variant (const).
   * @return Const reference to the active @ref EventVariant.
   */
  [[nodiscard]] const EventVariant& event_data() const { return m_concrete_event; }

  /**
   * @brief Monotonic timestamp associated with the current contents.
   *
   * @return The tick count from `steady_clock` since epoch (implementation-defined units).
   */
  [[nodiscard]] std::intmax_t timestamp() const { return m_timestamp; }

private:
  EventVariant m_concrete_event{NilEvent{}};
  std::intmax_t m_timestamp{std::chrono::steady_clock::now().time_since_epoch().count()};
};

}  // namespace observe

#endif  // MGUID65_OBSERVE_EVENT_BASE_HPP