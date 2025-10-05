/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_COMMON_HPP
#define MGUID65_OBSERVE_COMMON_HPP

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>
#include <variant>

namespace observe {

/**
 * @brief Specifies how a dispatcher or async subscriber should be launched
 */
enum class LaunchType {
  now,      // launch the worker thread now in the constructor
  deferred  // manually call start to launch the worker thread
};

template <typename Event>
class Dispatcher;

template <typename Event>
class Publisher;

/**
 * @brief Composite key that identifies a route by publisher and event.
 *
 * Typical usage is as a key in hash-based containers (e.g. `std::unordered_map`)
 * to connect a publisher with a specific event name.
 */
struct RouteKey {
  std::string publisher;  ///< Publisher identifier (e.g., component or subsystem name).
  std::string event;      ///< Event identifier (e.g., event name or type tag).

  /**
   * @brief Equality comparison based on both @ref publisher and @ref event.
   * @param o The other key to compare with.
   * @return `true` if both publisher and event match; otherwise `false`.
   */
  bool operator==(const RouteKey& o) const noexcept { return publisher == o.publisher && event == o.event; }
};

/**
 * @brief Hash functor for @ref RouteKey suitable for `std::unordered_*` containers.
 *
 * Combines the hashes of the publisher and event strings using a 64-bit mix
 * constant (inspired by boost/hash_combine).
 */
struct RouteKeyHash {
  /**
   * @brief Computes the hash value for a route key.
   * @param k The route key.
   * @return The combined hash.
   */
  size_t operator()(const RouteKey& k) const noexcept {
    const auto h1 = std::hash<std::string>{}(k.publisher);
    const auto h2 = std::hash<std::string>{}(k.event);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
  }
};

namespace detail {

/**
 * @brief Variable-template trait base: defaults to `false`.
 *
 * Specialized below for `std::variant` to detect whether a variant can hold a `Type`.
 *
 * @tparam Type The candidate type.
 * @tparam Variant The container (typically a `std::variant<...>`).
 */
template <typename Type, typename Variant>
inline constexpr bool CanHoldV = false;

/**
 * @brief Trait: `true` if `Variant` is a `std::variant` that can hold `Type`.
 *
 * @tparam Type The candidate type to check.
 * @tparam VariantTypes The types contained by the `std::variant`.
 */
template <typename Type, typename... VariantTypes>
inline constexpr bool CanHoldV<Type, std::variant<VariantTypes...>> = (... or std::is_same_v<Type, VariantTypes>);

/**
 * @brief Concept that is satisfied when `Variant` is a `std::variant` that can hold `Type`.
 *
 * @tparam Type The candidate type.
 * @tparam Variant The variant type to test.
 */
template <typename Type, typename Variant>
concept CanHold = CanHoldV<Type, Variant>;

/**
 * @brief A small wrapper for compile-time string literals with constexpr comparisons.
 *
 * Provides `operator==` against other `StringLiteral`s and `std::string_view`,
 * as well as conversion/view accessors. The stored array includes the null terminator.
 *
 * @tparam NSize The size of the character array, including the null terminator.
 */
template <size_t NSize>
struct StringLiteral {
  /**
   * @brief Default constructor (value-initializes the internal buffer).
   */
  // NOLINTBEGIN(google-explicit-constructor)
  constexpr StringLiteral() noexcept = default;
  /**
   * @brief Construct from a C-style string literal of the same size.
   *
   * This constructor is intentionally non-explicit to allow natural usage
   * in template arguments and comparisons at compile time.
   *
   * @param str The source character array (must be exactly `NSize` long).
   */
  constexpr explicit(false) StringLiteral(char const (&str)[NSize]) : value{} { std::copy_n(str, NSize, value); }
  // NOLINTEND(google-explicit-constructor)

  /**
   * @brief Compile-time equality comparison with another @ref StringLiteral.
   * @tparam MSize Other literal size (including null terminator).
   * @param other The other literal to compare against.
   * @return `true` if sizes match and all characters (including '\0') are equal.
   */
  template <size_t MSize>
  [[nodiscard]] constexpr bool operator==(StringLiteral<MSize> other) const {
    constexpr auto equal = [](const auto& lhs, const auto& rhs) {
      for (size_t i{0}; i < NSize; i++) {
        if (lhs.value[i] != rhs.value[i]) { return false; }
      }
      return true;
    };
    return MSize == NSize && equal(*this, other);
  }

  /**
   * @brief Equality comparison with a string view (ignores the trailing '\0').
   * @param sv The string view to compare with.
   * @return `true` if the textual contents (without the null terminator) are equal.
   */
  [[nodiscard]] constexpr bool operator==(const std::string_view sv) const { return sv == std::string_view{value, size - 1}; }

  /**
   * @brief Implicit conversion to `std::string_view` (excludes the null terminator).
   * @return A view of the character sequence without the trailing '\0'.
   */
  [[nodiscard]] constexpr explicit operator std::string_view() const { return std::string_view{value, size - 1}; }

  /**
   * @brief Returns a `std::string_view` to the stored characters (excludes the null terminator).
   * @return A view of the character sequence without the trailing '\0'.
   */
  [[nodiscard]] constexpr std::string_view view() const { return std::string_view{value, size - 1}; }

  char value[NSize];
  static constexpr size_t size{NSize};
};

/**
 * @brief Deduction guide for @ref StringLiteral to infer `NSize`.
 * @tparam NSize Deduced from the passed array.
 */
template <size_t NSize>
StringLiteral(const char (&)[NSize]) -> StringLiteral<NSize>;

}  // namespace detail
}  // namespace observe

#endif  // MGUID65_OBSERVE_COMMON_HPP
