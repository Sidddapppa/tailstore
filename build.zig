const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const libtailscale_dep = b.dependency("libtailscale", .{});
    const leopard_dep = b.dependency("leopard", .{});
    const mvzr_dep = b.dependency("mvzr", .{
        .target = target,
        .optimize = optimize,
    });
    const sqlite_dep = b.dependency("sqlite", .{
        .target = target,
        .optimize = optimize,
    });
    const zdt_dep = b.dependency("zdt", .{
        .target = target,
        .optimize = optimize,
    });

    const go_build = b.addSystemCommand(&.{
        "go", "build", "-buildmode=c-shared", "-o",
    });
    const libtailscale_so = go_build.addOutputFileArg("libtailscale.so");
    go_build.setCwd(libtailscale_dep.path("."));
    go_build.setEnvironmentVariable("CGO_ENABLED", "1");

    const testcontrol_build = b.addSystemCommand(&.{
        "go", "build", "-o",
    });
    const testcontrol_bin = testcontrol_build.addOutputFileArg("testcontrol");
    testcontrol_build.addFileArg(b.path("tools/testcontrol/main.go"));
    testcontrol_build.setCwd(libtailscale_dep.path("."));
    const install_testcontrol = b.addInstallBinFile(testcontrol_bin, "testcontrol");
    b.getInstallStep().dependOn(&install_testcontrol.step);

    const translate_c = b.addTranslateC(.{
        .root_source_file = libtailscale_dep.path("tailscale.h"),
        .target = target,
        .optimize = optimize,
    });
    const tailscale_mod = translate_c.createModule();

    const leopard_lib = b.addLibrary(.{
        .name = "leopard",
        .linkage = .static,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
        }),
    });
    leopard_lib.root_module.addIncludePath(leopard_dep.path("."));
    leopard_lib.root_module.addCSourceFiles(.{
        .root = leopard_dep.path("."),
        .files = &.{
            "leopard.cpp",
            "leopard2.cpp",
            "Leopard2Backend.cpp",
            "Leopard2BackendScalar.cpp",
            "Leopard2CpuFeatures.cpp",
            "Leopard2Plan.cpp",
            "LeopardCommon.cpp",
            "LeopardFF8.cpp",
            "LeopardFF16.cpp",
        },
        .flags = &.{"-std=c++11"},
    });
    leopard_lib.root_module.link_libcpp = true;

    const leopard2_translate_c = b.addTranslateC(.{
        .root_source_file = leopard_dep.path("leopard2.h"),
        .target = target,
        .optimize = optimize,
    });
    const leopard2_mod = leopard2_translate_c.createModule();

    const exe = b.addExecutable(.{
        .name = "tailstore",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/cli.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
                .{ .name = "zdt", .module = zdt_dep.module("zdt") },
            },
        }),
    });

    exe.root_module.linkLibrary(leopard_lib);

    exe.root_module.addLibraryPath(libtailscale_so.dirname());
    exe.root_module.addRPath(libtailscale_so.dirname());
    exe.root_module.linkSystemLibrary("tailscale", .{});
    exe.root_module.link_libc = true;
    exe.step.dependOn(&go_build.step);

    b.installArtifact(exe);

    const run_step = b.step("run", "Run the app");

    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);

    run_cmd.step.dependOn(b.getInstallStep());

    run_cmd.addPassthruArgs();

    const test_filter = b.option([]const u8, "test-filter", "Filter unit tests by name");

    const tailstore_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "tailscale", .module = tailscale_mod },
            .{ .name = "leopard2", .module = leopard2_mod },
            .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
            .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            .{ .name = "zdt", .module = zdt_dep.module("zdt") },
        },
    });
    tailstore_mod.linkLibrary(leopard_lib);
    tailstore_mod.addLibraryPath(libtailscale_so.dirname());
    tailstore_mod.addRPath(libtailscale_so.dirname());
    tailstore_mod.linkSystemLibrary("tailscale", .{});
    tailstore_mod.link_libc = true;

    const unit_tests = b.addTest(.{
        .root_module = tailstore_mod,
        .filters = if (test_filter) |f| &.{f} else &.{},
    });
    unit_tests.step.dependOn(&go_build.step);

    const run_unit_tests = b.addRunArtifact(unit_tests);
    run_unit_tests.has_side_effects = true;

    const e2e_options = b.addOptions();
    e2e_options.addOption([]const u8, "testcontrol_bin", "zig-out/bin/testcontrol");
    e2e_options.addOption([]const u8, "node_bin", "zig-out/bin/tailstore");

    const e2e_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/e2e.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailstore", .module = tailstore_mod },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
    });
    e2e_tests.root_module.addOptions("e2e_config", e2e_options);
    e2e_tests.step.dependOn(&go_build.step);

    const run_e2e_tests = b.addRunArtifact(e2e_tests);
    run_e2e_tests.has_side_effects = true;
    run_e2e_tests.setCwd(b.path("."));
    run_e2e_tests.step.dependOn(b.getInstallStep());

    const e2e_test_step = b.step("test-e2e", "Run multi-process E2E integration tests against local testcontrol");
    e2e_test_step.dependOn(&run_e2e_tests.step);

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_unit_tests.step);
}
