# ============ ROOM (критично!) ============
-keep class * extends androidx.room.RoomDatabase { *; }
-keep @androidx.room.Entity class * { *; }
-keep @androidx.room.Dao class * { *; }
-keep @androidx.room.Database class * { *; }
-keep @androidx.room.TypeConverter class * { *; }
-keep class androidx.room.RoomDatabase_Impl { *; }
-keep class * extends androidx.room.RoomDatabase_Impl { *; }
-keepclassmembers class * extends androidx.room.RoomDatabase { *; }
-keep class androidx.room.** { *; }
-dontwarn androidx.room.paging.**

# ============ COMPOSE (критично!) ============
-keep class androidx.compose.runtime.** { *; }
-keep class androidx.compose.ui.** { *; }
-keep class androidx.compose.foundation.** { *; }
-keep class androidx.compose.material3.** { *; }
-keep class androidx.compose.animation.** { *; }
-keep class androidx.compose.animation.core.** { *; }
-keep class androidx.navigation.** { *; }
-keep class androidx.lifecycle.** { *; }
-keep class androidx.activity.** { *; }
-keep class androidx.compose.runtime.Composer** { *; }
-keep class androidx.compose.runtime.ComposerKt { *; }
-keepclassmembers class **$$Composable* { *; }
-keep class **$$Composable* { *; }
-keep @androidx.compose.runtime.Composable class * { *; }
-keepclassmembers class * { @androidx.compose.runtime.Composable <methods>; }
-dontwarn androidx.compose.**

# ============ TV MATERIAL ============
-keep class androidx.tv.** { *; }

# ============ OKHTTP ============
-keepattributes Signature
-keepattributes *Annotation*
-keep class okhttp3.** { *; }
-keep interface okhttp3.** { *; }
-dontwarn okhttp3.internal.platform.**

# ============ KOTLIN COROUTINES ============
-keepnames class kotlinx.coroutines.internal.MainDispatcherFactory {}
-keepnames class kotlinx.coroutines.CoroutineExceptionHandler {}
-keepclassmembers class kotlinx.coroutines.** { volatile <fields>; }
-keep class kotlinx.coroutines.** { *; }

# ============ JSON ============
-keep class org.json.** { *; }

# ============ НАШ КОД ============
-keep class com.speedtest.tv.** { *; }
-keepclassmembers class com.speedtest.tv.** { *; }

# ============ ОБЩИЕ ============
-keepattributes *Annotation*, Signature, InnerClasses, EnclosingMethod, Exceptions
-keepattributes SourceFile, LineNumberTable
-renamesourcefileattribute SourceFile