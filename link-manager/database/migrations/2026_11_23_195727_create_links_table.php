<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    /**
     * Run the migrations.
     */
    public function up(): void
    {
        Schema::create('links', function (Blueprint $table) {
            $table->id();
            $table->string('url', 2048)->unique();
            $table->string('title')->nullable();
            $table->string('category')->nullable()->default('unknown')->index();
            $table->string('status')->nullable()->default('pending')->index();
            $table->unsignedSmallInteger('http_status')->nullable();
            $table->text('snippet')->nullable();
            $table->string('source')->nullable();
            
            $table->string('tags')->nullable();
            $table->text('description')->nullable();

            $table->timestamps();
        });
    }

    /**
     * Reverse the migrations.
     */
    public function down(): void
    {
        Schema::dropIfExists('links');
    }
};
