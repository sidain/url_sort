<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

class Link extends Model
{
    protected $fillable = [
        'url',
        'title',
        'category',
        'status',
        'http_status',
        'snippet',
        'source',
        'tags',
        'description',
    ];
}
